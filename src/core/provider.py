import time

from starlette.requests import Request
from starlette.responses import RedirectResponse, Response
from starlette_admin.auth import AdminUser, AuthProvider
from starlette_admin.exceptions import LoginFailed

from src.core.config import settings


class MyAuthProvider(AuthProvider):
    async def login(
        self,
        username: str,
        password: str,
        remember_me: bool,
        request: Request,
        response: Response,
    ) -> Response:
        raise LoginFailed('Entre pelo Keycloak para acessar a auditoria.')

    async def is_authenticated(self, request: Request) -> bool:
        user = request.session.get('audit_user')
        if not isinstance(user, dict):
            return False
        if user.get('expires_at', 0) <= int(time.time()):
            request.session.clear()
            return False
        roles = user.get('roles', [])
        if not isinstance(roles, list) or settings.KEYCLOAK_ADMIN_ROLE not in roles:
            request.session.clear()
            return False
        request.state.user = user
        return True

    def get_admin_user(self, request: Request) -> AdminUser:
        user = getattr(request.state, 'user', {})
        return AdminUser(
            username=user.get('name') or user.get('username') or 'Administrador'
        )

    async def render_login(self, request: Request, admin) -> Response:
        origin = settings.AUDIT_PUBLIC_ORIGIN.rstrip('/')
        return RedirectResponse(f'{origin}/audit/auth/login', status_code=303)

    async def logout(self, request: Request, response: Response) -> Response:
        request.session.clear()
        return response
