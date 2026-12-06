"""Servidor HTTP de gerenciamento (porta 8081 por padrão).

Separado da porta da aplicação (8000, painel admin) para que health checks e
/metrics fiquem apenas na rede interna do Docker, raspados pelo Prometheus e
sondados pelo Blackbox da stack atelie-observability, sem passar pelo proxy.

Rotas:
- GET /health/liveness  -> processo vivo (não consulta dependências)
- GET /health/readiness -> 200 se o banco responde ao SELECT 1, senão 503
- GET /metrics          -> métricas no formato Prometheus
"""

import asyncio
import contextlib
from collections.abc import AsyncIterator, Generator

import uvicorn
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy.ext.asyncio import AsyncEngine
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from src.core.config import settings
from src.core.logger import setup_trigger_logger
from src.infra.observability.health import (
    cancel_pending_check,
    check_database,
    watch_database,
)
from src.infra.observability.metrics import register_pool_collector

logger = setup_trigger_logger()


def create_management_app(engine: AsyncEngine) -> Starlette:
    async def liveness(request: Request) -> JSONResponse:
        return JSONResponse({'status': 'UP'})

    async def readiness(request: Request) -> JSONResponse:
        result = await check_database(engine, settings.HEALTH_DB_TIMEOUT_SECONDS)
        database = {
            'status': 'UP' if result.ok else 'DOWN',
            'duration_ms': round(result.duration_seconds * 1000, 2),
        }
        if result.error:
            database['error'] = result.error
        return JSONResponse(
            {
                'status': 'UP' if result.ok else 'DOWN',
                'components': {'database': database},
            },
            status_code=200 if result.ok else 503,
        )

    async def metrics(request: Request) -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return Starlette(
        routes=[
            Route('/health/liveness', liveness),
            Route('/health/readiness', readiness),
            Route('/metrics', metrics),
        ]
    )


class _ManagementServer(uvicorn.Server):
    """Servidor uvicorn secundário que não captura sinais do processo.

    O uvicorn principal (porta 8000) já trata SIGINT/SIGTERM; este servidor é
    encerrado pelo lifespan da aplicação.
    """

    @contextlib.contextmanager
    def capture_signals(self) -> Generator[None, None, None]:
        yield


@contextlib.asynccontextmanager
async def management_server(engine: AsyncEngine) -> AsyncIterator[None]:
    """Sobe o servidor de gerenciamento e o monitor do banco durante o lifespan."""
    if not settings.MANAGEMENT_ENABLED:
        yield
        return

    register_pool_collector(engine)
    server = _ManagementServer(
        uvicorn.Config(
            create_management_app(engine),
            host=settings.MANAGEMENT_HOST,
            port=settings.MANAGEMENT_PORT,
            lifespan='off',
            access_log=False,
            log_level='warning',
        )
    )
    server_task = asyncio.create_task(server.serve(), name='management-server')
    watcher_task = asyncio.create_task(
        watch_database(
            engine,
            settings.HEALTH_DB_CHECK_INTERVAL_SECONDS,
            settings.HEALTH_DB_TIMEOUT_SECONDS,
        ),
        name='database-watcher',
    )
    logger.info(f'Servidor de gerenciamento na porta {settings.MANAGEMENT_PORT}')

    try:
        yield
    finally:
        watcher_task.cancel()
        server.should_exit = True
        with contextlib.suppress(asyncio.CancelledError):
            await watcher_task
        cancel_pending_check()
        await server_task
