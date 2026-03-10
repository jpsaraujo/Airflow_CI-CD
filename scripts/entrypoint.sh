#!/usr/bin/env bash
# entrypoint.sh — Inicialização do container Airflow

set -euo pipefail

# Aguarda o banco de dados ficar disponível
airflow db check-migrations --migration-wait-timeout=60

# Inicializa o DB (idempotente)
airflow db migrate

# Cria o usuário admin se não existir
airflow users create \
    --username "${_AIRFLOW_WWW_USER_USERNAME:-admin}" \
    --password "${_AIRFLOW_WWW_USER_PASSWORD:-admin}" \
    --firstname "Admin" \
    --lastname "User" \
    --role Admin \
    --email admin@example.com 2>/dev/null || true

exec "$@"
