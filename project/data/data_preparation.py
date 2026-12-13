"""
Data Preparation Script for Instacart Market Basket Analysis
=============================================================

RUN:
    cd project && python -m data.data_preparation
    cd project && python -m data.data_preparation --upload-only
    (import `from data.utils import ...` requires running as a module from project/)

INPUT:  data/raw/*.csv (Instacart source CSVs)
OUTPUT (local): data/batches/batch_NN/{orders,order_products}.csv
OUTPUT (MinIO): reference/, batches/ in instacart-bucket
ENV:    project/.env — credentials & region (S3_ROOT_USER, S3_ROOT_PASSWORD, S3_REGION);
        data/.env.data — pipeline parameters only (no credentials stored there).

STRATEGY & ARCHITECTURE:
------------------------
1. PARTITIONING:
   The dataset is split into 30 synthetic batches using hash-based partitioning
   on user_id (hash(user_id) % 30). In CPython hash(int) == int and PYTHONHASHSEED
   does not affect integers, so batch_num == user_id % NUM_BATCHES — deterministic
   across runs and machines; SQL-equivalent for DDS/dbt: MOD(user_id, 30).
   This guarantees that ALL orders of a single
   user land in the same batch. This is critical for downstream DDS layer
   processing, especially for SCD Type 2 dimensions (e.g., dim_users), where
   we need to see a user's complete purchase history in one batch rather than
   fragmented across multiple "days".

2. DATA CLEANING:
   - 'test' eval_set is DISCARDED entirely. These orders lack product_id data,
     making it impossible to join with order_products tables.
   - 'prior' and 'train' eval_sets are MERGED into a single unified order_products
     stream. A synthetic column `_source` tracks the original origin (prior/train)
     for data lineage purposes.

3. MEMORY MANAGEMENT:
   Pandas chunking is used throughout to support the full dataset (~33 million
   rows in order_products) without exceeding the 32GB RAM limit. The script
   maintains only an order_id -> batch_num mapping dictionary in memory
   (a Python dict of ~0.4-0.5 GB for ~3.35M orders), processing everything
   else in streaming fashion.

OUTPUT STRUCTURE (MinIO - instacart-bucket):
--------------------------------------------
reference/
├── aisles.csv
├── departments.csv
└── products.csv

batches/
├── batch_00/
│   ├── orders.csv
│   └── order_products.csv
├── batch_01/
│   ├── orders.csv
│   └── order_products.csv
...
└── batch_29/
    ├── orders.csv
    └── order_products.csv

AIRFLOW INTEGRATION:
--------------------
Each batch is independent and idempotent. Airflow DAGs can trigger loading of
specific batches via execution_date mapping or manual trigger parameters.

AUTHOR: Alexander
PROJECT: OTUS DE-2026-06 Project work (Instacart DWH)
DATE: October 2026
"""

import argparse
import logging
import os
from pathlib import Path

import boto3
import pandas as pd
from botocore.client import Config
from botocore.exceptions import ClientError, EndpointConnectionError
from dotenv import load_dotenv
from tqdm import tqdm

from data.utils import first_required, to_int

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# === PATHS ===
BASE_DIR = Path(__file__).resolve().parent       # project/data
PROJECT_DIR = BASE_DIR.parent                    # project
RAW_DIR = BASE_DIR / 'raw'                       # исходные CSV Instacart
BATCHES_DIR = BASE_DIR / 'batches'               # результат партиционирования

# === ENV ===
# Приоритет: реальное окружение (Airflow env_file) > data/.env.data > project/.env.
# load_dotenv(override=False) не перетирает уже установленные переменные,
# поэтому файл, загруженный ПЕРВЫМ, выигрывает при совпадении ключей.
for env_path in (BASE_DIR / '.env.data', PROJECT_DIR / '.env'):
    if env_path.is_file():
        load_dotenv(env_path)
    else:
        logger.warning('Env file not found: %s', env_path)

MINIO_ENDPOINT = os.getenv('MINIO_ENDPOINT', default='http://localhost:9000')
MINIO_ACCESS_KEY = first_required('MINIO_ACCESS_KEY', 'S3_ROOT_USER')
MINIO_SECRET_KEY = first_required('MINIO_SECRET_KEY', 'S3_ROOT_PASSWORD')
BUCKET_NAME = os.getenv('BUCKET_NAME', default='instacart-bucket')
SIGNATURE_VERSION = os.getenv('SIGNATURE_VERSION', default='s3v4')
REGION_NAME = os.getenv('S3_REGION') or 'us-east-1'

NUM_BATCHES = to_int(os.getenv('NUM_BATCHES'), default=30)                 # Number of synthetic batches (emulated "days")
ORDERS_CHUNKSIZE = to_int(os.getenv('ORDERS_CHUNKSIZE'), default=200_000)  # Rows per chunk for orders.csv processing
OP_CHUNKSIZE = to_int(os.getenv('OP_CHUNKSIZE'), default=200_000)          # Rows per chunk for order_products processing

# === MINIO CLIENT INITIALIZATION ===
s3 = boto3.client(
    's3',
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
    config=Config(signature_version=SIGNATURE_VERSION),
    region_name=REGION_NAME
)

# === CONSTANTS ===
REFERENCE_FILES = ['aisles.csv', 'departments.csv', 'products.csv']
ORDERS_COLUMNS = 'order_id,user_id,eval_set,order_number,order_dow,order_hour_of_day,days_since_prior_order'
OP_COLUMNS = 'order_id,product_id,add_to_cart_order,reordered,_source'
ORDERS_DTYPES: dict[str, str] = {
    'order_id': 'int64', 'user_id': 'int64', 'order_number': 'int64',
    'order_dow': 'int64', 'order_hour_of_day': 'int64',
}
OP_DTYPES: dict[str, str] = {
    'order_id': 'int64', 'product_id': 'int64', 'add_to_cart_order': 'int64', 'reordered': 'int64',
}


def _count_data_rows(path: Path) -> int:
    """Count data rows (excluding header) — fast binary newline scan for accurate tqdm totals."""
    lines = 0
    with path.open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            lines += block.count(b'\n')
    return max(lines - 1, 0)


def ensure_bucket() -> None:
    """Create MinIO bucket if it doesn't exist."""
    try:
        s3.head_bucket(Bucket=BUCKET_NAME)
    except EndpointConnectionError as e:
        logger.error(f"MinIO недоступен по адресу {MINIO_ENDPOINT}: {e}")
        raise
    except ClientError as e:
        code = e.response.get('Error', {}).get('Code')
        if code not in {'404', 'NoSuchBucket', 'NotFound'}:
            logger.error(
                'S3 error %s for bucket %s: проверьте S3_ROOT_USER/S3_ROOT_PASSWORD в project/.env',
                code, BUCKET_NAME
            )
            raise
        s3.create_bucket(Bucket=BUCKET_NAME)
        logger.info(f"Bucket '{BUCKET_NAME}' created successfully")
    else:
        logger.info(f"Bucket '{BUCKET_NAME}' already exists")


def upload_reference_data() -> None:
    """Upload static reference tables (aisles, departments, products)."""
    logger.info("Uploading reference data...")
    missing = [RAW_DIR / f for f in REFERENCE_FILES if not (RAW_DIR / f).is_file()]
    if missing:
        raise FileNotFoundError(
            "Reference CSV file(s) not found: "
            + ", ".join(str(p) for p in missing)
        )
    for filename in REFERENCE_FILES:
        s3_key = f'reference/{filename}'
        s3.upload_file(str(RAW_DIR / filename), BUCKET_NAME, s3_key)   # boto3-stubs: Filename: str
        logger.info(f"Uploaded: {filename} -> {s3_key}")


def prepare_orders() -> dict[int, int]:
    """
    Read orders.csv in chunks, filter out 'test' eval_set,
    assign batch numbers via user_id hash, and write to batch directories.

    Partitioning: batch_num == user_id % NUM_BATCHES
    (CPython hash(int) == int, PYTHONHASHSEED does not affect integers),
    SQL-equivalent for DDS/dbt: MOD(user_id, 30). Stable across runs and machines.

    Returns:
        dict[int, int]: Mapping of order_id -> batch_num for downstream processing
    """
    logger.info("Processing orders.csv...")
    orders_path = RAW_DIR / 'orders.csv'
    BATCHES_DIR.mkdir(parents=True, exist_ok=True)

    # Initialize batch directories and CSV files with headers (LF everywhere, D9)
    for i in range(NUM_BATCHES):
        batch_dir = BATCHES_DIR / f'batch_{i:02d}'
        batch_dir.mkdir(parents=True, exist_ok=True)
        (batch_dir / 'orders.csv').write_text(ORDERS_COLUMNS + '\n', encoding='utf-8', newline='\n')

    # Process orders in chunks
    orders_mapping: list[pd.DataFrame] = []  # Will store (order_id, batch_num) pairs
    total_orders = 0
    test_orders = 0

    with tqdm(total=_count_data_rows(orders_path), unit=' rows', desc='orders.csv') as progress:
        for chunk in pd.read_csv(orders_path, iterator=True, chunksize=ORDERS_CHUNKSIZE, dtype=ORDERS_DTYPES):
            progress.update(len(chunk))
            total_orders += len(chunk)
            test_orders += int((chunk['eval_set'] == 'test').sum())

            # Filter out test set (no product_id available)
            chunk = chunk[chunk['eval_set'] != 'test'].copy()

            # Assign batch number using deterministic hash of user_id
            # Python's modulo operator always returns non-negative for positive divisor
            # chunk['batch_num'] = chunk['user_id'].apply(lambda uid: hash(uid) % NUM_BATCHES)
            chunk['batch_num'] = chunk['user_id'] % NUM_BATCHES

            # DWH DDL requires INTEGER: 15.0 -> 15, NA stays empty (D10)
            chunk['days_since_prior_order'] = chunk['days_since_prior_order'].round().astype('Int64')

            # Store mapping for order_products processing
            orders_mapping.append(chunk[['order_id', 'batch_num']])

            # Distribute rows to corresponding batch files (append mode, no header)
            for batch_num, group in chunk.groupby('batch_num'):
                group.drop(columns=['batch_num']).to_csv(
                    BATCHES_DIR / f'batch_{batch_num:02d}' / 'orders.csv',
                    mode='a',
                    header=False,
                    index=False,
                    lineterminator='\n'
                )

    logger.info(f"Total orders read: {total_orders}, test orders filtered: {test_orders}")

    if not orders_mapping:
        raise RuntimeError(
            f"No orders left after filtering 'test' eval_set. "
            f"Check your sample: {test_orders}/{total_orders} orders were filtered out "
            f"(source: {orders_path})"
        )

    # Combine all mappings into a single dictionary
    orders_df = pd.concat(orders_mapping, ignore_index=True)
    order_to_batch: dict[int, int] = dict(zip(orders_df['order_id'].tolist(), orders_df['batch_num'].tolist()))

    logger.info(f"Orders processed: {len(orders_df)} orders distributed across {NUM_BATCHES} batches")
    return order_to_batch


def prepare_order_products(order_to_batch: dict[int, int]) -> None:
    """
    Read order_products__prior.csv and order_products__train.csv in chunks,
    merge with orders mapping to determine target batch, and write to batch files.

    Args:
        order_to_batch (dict[int, int]): Mapping of order_id -> batch_num from prepare_orders()
    """
    logger.info("Processing order_products (merging prior and train)...")
    logger.info(f"order_to_batch dictionary size: {len(order_to_batch)}")
    logger.info(f"Sample mappings (order_id -> batch_num): {list(order_to_batch.items())[:5]}")

    # Initialize batch files with headers (LF everywhere, D9)
    for i in range(NUM_BATCHES):
        (BATCHES_DIR / f'batch_{i:02d}' / 'order_products.csv').write_text(
            OP_COLUMNS + '\n', encoding='utf-8', newline='\n'
        )

    # Process prior and train datasets
    for source in ['prior', 'train']:
        op_path = RAW_DIR / f'order_products__{source}.csv'
        if not op_path.is_file():
            logger.error(f"File not found: {op_path}")
            continue
        logger.info(f"Reading {op_path.name} in chunks of {OP_CHUNKSIZE}...")
        mapped_rows = 0
        unmapped_rows = 0

        with tqdm(total=_count_data_rows(op_path), unit=' rows', desc=op_path.name) as progress:
            for chunk in pd.read_csv(op_path, iterator=True, chunksize=OP_CHUNKSIZE, dtype=OP_DTYPES):
                progress.update(len(chunk))

                # Add source tracking column
                chunk['_source'] = source

                # Map each order_id to its batch number
                chunk['batch_num'] = chunk['order_id'].map(order_to_batch)

                # Drop rows where order_id wasn't found in mapping
                # (These would be orders from the filtered 'test' set)
                unmapped = int(chunk['batch_num'].isna().sum())
                if unmapped == len(chunk):
                    # Whole chunk unmapped → likely a key type mismatch, surface diagnostics
                    logger.warning(
                        f"{op_path.name}: chunk of {len(chunk)} rows mapped to nothing. "
                        f"order_id dtype={chunk['order_id'].dtype}, "
                        f"mapping sample={list(order_to_batch.items())[:3]}"
                    )
                unmapped_rows += unmapped
                chunk = chunk.dropna(subset=['batch_num'])
                chunk['batch_num'] = chunk['batch_num'].astype(int)
                mapped_rows += len(chunk)

                # Distribute to batch files
                for batch_num, group in chunk.groupby('batch_num'):
                    group.drop(columns=['batch_num']).to_csv(
                        BATCHES_DIR / f'batch_{batch_num:02d}' / 'order_products.csv',
                        mode='a',
                        header=False,
                        index=False,
                        lineterminator='\n'
                    )

        logger.info(f"{op_path.name}: mapped {mapped_rows} rows, unmapped {unmapped_rows} rows")

    logger.info("order_products processing complete")


def upload_batches_to_minio() -> None:
    """Upload all prepared batch directories to MinIO."""
    logger.info("Uploading batches to MinIO...")

    missing = [
        BATCHES_DIR / f'batch_{i:02d}' / filename
        for i in range(NUM_BATCHES)
        for filename in ('orders.csv', 'order_products.csv')
        if not (BATCHES_DIR / f'batch_{i:02d}' / filename).is_file()
    ]
    if missing:
        raise FileNotFoundError(
            f"Missing {len(missing)} prepared batch file(s) under {BATCHES_DIR} "
            f"(first missing: {missing[0]}). Run without --upload-only to generate batches."
        )

    for i in tqdm(range(NUM_BATCHES), unit=' batch', desc='Uploading to MinIO'):
        batch_dir = f'batch_{i:02d}'
        for filename in ['orders.csv', 'order_products.csv']:
            local_path = BATCHES_DIR / batch_dir / filename
            s3_key = f'batches/{batch_dir}/{filename}'
            s3.upload_file(str(local_path), BUCKET_NAME, s3_key)
        logger.info(f"Uploaded {batch_dir} to MinIO")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments."""
    parser = argparse.ArgumentParser(
        description='Prepare Instacart CSV batches and upload reference/batches to MinIO.',
    )
    parser.add_argument(
        '--upload-only',
        action='store_true',
        help='Skip CSV partitioning and upload existing reference CSVs and data/batches/batch_00..NN to MinIO.',
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Main execution pipeline."""
    args = parse_args(argv)

    logger.info("=" * 60)
    if args.upload_only:
        logger.info("Starting MinIO upload-only pipeline (skipping CSV partitioning)")
    else:
        logger.info("Starting data preparation pipeline")
    logger.info(f"Target: {NUM_BATCHES} batches by user_id hash partitioning")
    logger.info("=" * 60)

    # Step 1: Prepare MinIO bucket
    ensure_bucket()

    # Step 2: Upload static reference data
    upload_reference_data()

    if not args.upload_only:
        # Step 3: Process orders and build mapping
        order_to_batch = prepare_orders()

        # Step 4: Process order_products using the mapping
        prepare_order_products(order_to_batch)

    # Step 5: Upload everything to MinIO
    upload_batches_to_minio()

    logger.info("=" * 60)
    logger.info("Data preparation completed successfully!")
    logger.info(f"Total batches uploaded: {NUM_BATCHES}")
    logger.info("=" * 60)


if __name__ == '__main__':
    main()