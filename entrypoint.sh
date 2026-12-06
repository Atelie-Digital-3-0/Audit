#!/bin/sh
set -e

echo "Executando migrações do banco de dados..."
alembic upgrade head

if [ -n "${OBS_MONITOR_PASSWORD:-}" ]; then
    echo "Sincronizando permissões do usuário obs_monitor..."
    python scripts/observability/setup_obs_monitor.py || true
fi

echo "Iniciando o FastAPI..."
exec uvicorn --host 0.0.0.0 --port 8000 src.main:app --proxy-headers --forwarded-allow-ips=*
