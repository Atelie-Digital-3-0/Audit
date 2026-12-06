"""Verificação de saúde do banco de auditoria.

Usada pelo endpoint de readiness e por uma tarefa periódica que mantém as
métricas atelie_audit_db_* atualizadas mesmo sem ninguém chamar o endpoint.
"""

import asyncio
import time
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from src.core.logger import db_query_source_var, setup_trigger_logger
from src.infra.observability.metrics import (
    DB_LAST_CHECK,
    DB_PING_DURATION,
    DB_POOL_CHECKOUT_DURATION,
    DB_UP,
)

logger = setup_trigger_logger('db.health')


@dataclass(frozen=True)
class DatabaseCheck:
    ok: bool
    duration_seconds: float
    error: str | None = None


async def _ping(engine: AsyncEngine) -> None:
    token = db_query_source_var.set('health')
    try:
        checkout_start = time.perf_counter()
        async with engine.connect() as conn:
            DB_POOL_CHECKOUT_DURATION.observe(time.perf_counter() - checkout_start)
            await conn.execute(text('SELECT 1'))
    finally:
        db_query_source_var.reset(token)


# Sondagem em andamento: com o banco travado, o cancelamento por timeout ainda
# espera o rollback da conexão, então a tarefa não é aguardada após o timeout e
# novas verificações não abrem outra conexão enquanto ela não terminar.
_inflight: asyncio.Task[None] | None = None


async def check_database(engine: AsyncEngine, timeout: float) -> DatabaseCheck:
    """Executa SELECT 1 com timeout e atualiza as métricas do banco."""
    global _inflight  # noqa: PLW0603 - estado único da sondagem em andamento
    start = time.perf_counter()
    error: str | None = None

    if _inflight is None or _inflight.done():
        _inflight = asyncio.create_task(_ping(engine), name='database-ping')
        # Consome o resultado mesmo se ninguém mais aguardar a tarefa.
        _inflight.add_done_callback(lambda t: t.cancelled() or t.exception())
    task = _inflight

    done, _ = await asyncio.wait({task}, timeout=timeout)
    if not done:
        error = 'timeout'
    elif task.cancelled():
        error = 'cancelled'
    elif (exc := task.exception()) is not None:
        # Só o tipo do erro: a mensagem pode conter host/usuário da conexão.
        error = type(exc).__name__

    duration = time.perf_counter() - start
    ok = error is None
    DB_UP.set(1 if ok else 0)
    DB_PING_DURATION.set(duration)
    DB_LAST_CHECK.set(time.time())
    if not ok:
        logger.warning(f'Banco de auditoria indisponível na verificação: {error}')
    return DatabaseCheck(ok=ok, duration_seconds=duration, error=error)


def cancel_pending_check() -> None:
    """Cancela a sondagem pendente (usado no encerramento da aplicação)."""
    if _inflight is not None and not _inflight.done():
        _inflight.cancel()


async def watch_database(engine: AsyncEngine, interval: float, timeout: float) -> None:
    """Repete a verificação do banco até a tarefa ser cancelada."""
    while True:
        await check_database(engine, timeout)
        await asyncio.sleep(interval)
