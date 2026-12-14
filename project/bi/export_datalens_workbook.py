#!/usr/bin/env python3
"""Экспорт workbook DataLens в JSON-артефакт для репозитория (TODO 4.5).

Использует meta-manager RPC (те же, что UI-диалог «Export workbook»,
EXPORT_WORKBOOK_ENABLED=true в docker-compose-datalens.yaml):
startWorkbookExport -> getWorkbookExportStatus (poll) ->
getWorkbookExportResult. Результат data.export сохраняется как JSON
(формат совпадает с кнопкой Download в UI: JSON.stringify без отступов).

Экспорт содержит структуру workbook (датасеты/чарты/дашборд) с ID
локального стенда — это артефакт для репозитория и защиты; воспроизведение
на другом стенде выполняется скриптами provision_datalens*.py (по именам).

Запуск (из project/, пароли через env):
  set -a; source .env; set +a
  python3 bi/export_datalens_workbook.py
  # другой хост/порт и путь:
  DATALENS_BASE_URL=http://192.168.10.109:8088 python3 bi/export_datalens_workbook.py \
      --output bi/exports/instacart-dwh-workbook.json

Перед коммитом проверяется отсутствие секретов: экспорт не должен содержать
пароль подключения (backend маскирует его); при обнаружении — fail-fast.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error

from provision_datalens import DataLensClient


def export_workbook(client: DataLensClient, workbook_id: str,
                    timeout_sec: int = 300) -> dict:
    resp = client.post("/gateway/root/metaManager/startWorkbookExport",
                       {"workbookId": workbook_id})
    export_id = resp["exportId"]
    print(f"[ok] экспорт запущен: {export_id}")

    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        status = client.post("/gateway/root/metaManager/getWorkbookExportStatus",
                             {"exportId": export_id})
        state = status.get("status")
        print(f"  статус: {state}, прогресс: {status.get('progress')}")
        if state == "success":
            break
        if state in ("fatal-error", "notification-error"):
            raise RuntimeError(f"экспорт упал: {status.get('notifications')}")
        time.sleep(2)
    else:
        raise RuntimeError(f"экспорт не завершился за {timeout_sec} с")

    result = client.post("/gateway/root/metaManager/getWorkbookExportResult",
                         {"exportId": export_id})
    return result["data"]["export"]


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("--base-url",
                        default=os.environ.get("DATALENS_BASE_URL")
                        or f"http://localhost:{os.environ.get('UI_PORT') or '8088'}")
    parser.add_argument("--admin-login",
                        default=os.environ.get("DATALENS_ADMIN_LOGIN") or "admin")
    parser.add_argument("--admin-password",
                        default=os.environ.get("AUTH_ADMIN_PASSWORD") or "admin")
    parser.add_argument("--workbook-title", default="Instacart DWH")
    parser.add_argument("--output",
                        default=os.path.join(os.path.dirname(__file__),
                                             "exports", "instacart-dwh-workbook.json"))
    args = parser.parse_args()

    try:
        client = DataLensClient(args.base_url)
        client.signin(args.admin_login, args.admin_password)
        workbook_id = client.find_workbook(args.workbook_title)
        if not workbook_id:
            print(f"[error] workbook «{args.workbook_title}» не найден",
                  file=sys.stderr)
            return 1
        export = export_workbook(client, workbook_id)

        # fail-fast на секретах: пароль подключения не должен попасть в git
        raw = json.dumps(export, ensure_ascii=False)
        for secret in (args.admin_password,
                       os.environ.get("INSTACART_DATALENS_RO_PASSWORD")
                       or "datalens_ro_secret"):
            if secret and secret in raw:
                print("[error] экспорт содержит секрет — не сохраняем",
                      file=sys.stderr)
                return 1

        os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
        with open(args.output, "w", encoding="utf-8") as f:
            f.write(raw)
        size_kb = os.path.getsize(args.output) / 1024
        print(f"[ok] экспорт сохранён: {args.output} ({size_kb:.1f} KB)")
        return 0
    except (RuntimeError, KeyError, ConnectionError, urllib.error.URLError) as exc:
        print(f"[error] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())