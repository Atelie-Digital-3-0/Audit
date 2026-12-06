import time

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from src.core.config import settings
from src.infra.observability.metrics import (
    DB_POOL_CHECKOUT_DURATION,
    register_pool_collector,
)


def build_async_engine(database_url: str | None = None) -> AsyncEngine:
    options = (
        f'-c search_path={settings.DATABASE_SCHEMA} '
        f'-c statement_timeout={settings.DB_STATEMENT_TIMEOUT_MS}'
    )
    eng = create_async_engine(
        database_url or settings.DATABASE_URL,
        pool_size=settings.DB_POOL_SIZE,
        max_overflow=settings.DB_MAX_OVERFLOW,
        pool_timeout=settings.DB_POOL_TIMEOUT_SECONDS,
        pool_recycle=settings.DB_POOL_RECYCLE_SECONDS,
        pool_pre_ping=True,
        connect_args={
            'application_name': settings.SERVICE_NAME,
            'options': options,
        },
    )
    register_pool_collector(eng)
    return eng


engine = build_async_engine()


class Base(DeclarativeBase):
    pass


async def get_session():
    start = time.perf_counter()
    async with AsyncSession(engine, expire_on_commit=False) as session:
        await session.connection()
        DB_POOL_CHECKOUT_DURATION.observe(time.perf_counter() - start)
        yield session
