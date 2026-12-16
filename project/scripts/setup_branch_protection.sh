#!/usr/bin/env bash
# Настройка защиты ветки master в GitHub.
# Соответствует Git Workflow проекта: в master напрямую ничего не коммитим –
# только через PR с зелёным CI. Идемпотентно (PUT перезаписывает правила).
#
# Требует gh CLI с правами admin на репозиторий.
# Использование: bash scripts/setup_branch_protection.sh [OWNER/REPO] [BRANCH]
#
# Ключевые решения (согласованы с владельцем 16.12):
# - required_status_checks.strict=false: не требовать up-to-date ветку
#   (соло-репозиторий, лишний friction при последовательных PR);
# - required_approving_review_count=0: PR обязателен, но approvals не нужны
#   (владелец не может approve собственный PR);
# - enforce_admins=false: admin bypass для владельца – CI-job-ы триггерятся
#   только путями project/**, поэтому hw-only PR (hw01..hw08) не получат
#   required checks и иначе заблокировались бы навсегда; владелец мержит
#   такие PR через «Merge without waiting for requirements»;
# - required_linear_history=false: история PR – merge-коммиты;
# - checks с app_id=15368 (GitHub Actions): гейт засчитывает только checks
#   этого приложения, а не любые сторонние статусы с тем же именем.
set -euo pipefail

REPO="${1:-AlexNika/2026-06-otus-de-nikolaev}"
BRANCH="${2:-master}"

gh api --method PUT "repos/$REPO/branches/$BRANCH/protection" --input - <<'JSON'
{
  "required_status_checks": {
    "strict": false,
    "checks": [
      {"context": "Python lint (ruff)", "app_id": 15368},
      {"context": "SQL lint (sqlfluff)", "app_id": 15368},
      {"context": "Docker Compose validation", "app_id": 15368},
      {"context": "Unit tests (pytest)", "app_id": 15368},
      {"context": "DWH + dbt smoke (PostgreSQL 16)", "app_id": 15368},
      {"context": "Airflow image build", "app_id": 15368},
      {"context": "Docs site build", "app_id": 15368}
    ]
  },
  "enforce_admins": false,
  "required_pull_request_reviews": {
    "required_approving_review_count": 0,
    "dismiss_stale_reviews": false,
    "require_code_owner_reviews": false
  },
  "restrictions": null,
  "required_linear_history": false,
  "allow_force_pushes": false,
  "allow_deletions": false,
  "block_creations": false,
  "required_conversation_resolution": true,
  "lock_branch": false,
  "allow_fork_syncing": false
}
JSON

echo "BRANCH PROTECTION OK: $REPO@$BRANCH (PR + 7 required CI checks, admin bypass)"
