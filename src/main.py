import asyncio
import sys
import time

from fastapi import FastAPI
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.middleware.sessions import SessionMiddleware
from starlette.requests import Request
from starlette_admin.contrib.sqla import Admin

from src.core.config import settings
from src.core.database import engine
from src.core.logger import (
    db_query_source_var,
    extract_w3c_traceparent,
    span_id_var,
    trace_id_var,
)
from src.core.provider import MyAuthProvider
from src.infra.messaging.broker import lifespan
from src.infra.observability.metrics import ADMIN_REQUEST_DURATION, ADMIN_REQUESTS_TOTAL
from src.models.log import AuditLog, AuditLogView

if sys.platform == 'win32':
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


def _classify_admin_route(path: str) -> str:
    if path.startswith('/audit/api/'):
        return '/audit/api'
    if path.startswith('/audit/export/'):
        return '/audit/export'
    if path.startswith(('/audit/sign-in', '/audit/sign-out')):
        return '/audit/auth'
    if path.startswith('/audit/statics/'):
        return '/audit/statics'
    if path.startswith('/audit'):
        return '/audit/ui'
    return '/other'


class AdminObservabilityMiddleware(BaseHTTPMiddleware):
    """Marca consultas SQL vindas do painel admin e registra métricas HTTP RED."""

    async def dispatch(self, request: Request, call_next):
        src_token = db_query_source_var.set('admin')
        trace_id, span_id = extract_w3c_traceparent(dict(request.headers))
        t_token = trace_id_var.set(trace_id)
        s_token = span_id_var.set(span_id)
        route = _classify_admin_route(request.url.path)
        method = request.method.upper()
        start = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            if trace_id:
                response.headers['X-Trace-Id'] = trace_id
            return response
        finally:
            duration = time.perf_counter() - start
            if route != '/audit/statics':
                status_class = f'{status_code // 100}xx'
                ADMIN_REQUESTS_TOTAL.labels(
                    method=method, route=route, status_class=status_class
                ).inc()
                ADMIN_REQUEST_DURATION.labels(method=method, route=route).observe(
                    duration
                )
            db_query_source_var.reset(src_token)
            trace_id_var.reset(t_token)
            span_id_var.reset(s_token)


app = FastAPI(
    title=settings.PROJECT_NAME,
    description=settings.DESCRIPTION,
    version=settings.VERSION,
    lifespan=lifespan,
)

app.add_middleware(AdminObservabilityMiddleware)
app.add_middleware(SessionMiddleware, secret_key=settings.MIDDLEWARE_STARTLETTE)

admin = Admin(
    engine,
    title='Ateliê Digital - Auditoria',
    base_url='/audit/',
    auth_provider=MyAuthProvider(login_path='/sign-in', logout_path='/sign-out'),
)

admin.add_view(AuditLogView(AuditLog))

admin.mount_to(app)
