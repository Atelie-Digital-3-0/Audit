import base64
import hashlib
import logging
import re
import secrets
import time
from urllib.parse import urlencode

import httpx
from fastapi import APIRouter, HTTPException, Request
from starlette.responses import HTMLResponse, RedirectResponse, Response

from src.core.config import settings

router = APIRouter()
logger = logging.getLogger(__name__)


def _realm_path(path: str) -> str:
    realm = settings.KEYCLOAK_REALM
    return f'/realms/{realm}/protocol/openid-connect/{path}'


def _callback_url() -> str:
    return f"{settings.AUDIT_PUBLIC_ORIGIN.rstrip('/')}/audit/auth/callback"


@router.get('/audit/auth/login', include_in_schema=False)
async def start_keycloak_login(request: Request) -> RedirectResponse:
    state = secrets.token_urlsafe(32)
    verifier = base64.urlsafe_b64encode(secrets.token_bytes(32)).rstrip(b'=').decode()
    challenge = base64.urlsafe_b64encode(
        hashlib.sha256(verifier.encode()).digest()
    ).rstrip(b'=').decode()

    # Cada aba mantém sua própria tentativa até a conclusão ou expiração.
    now = int(time.time())
    pending = request.session.get('oidc_pending', {})
    pending = {key: item for key, item in pending.items() if item[1] > now}
    pending = dict(list(pending.items())[-4:])
    pending[state] = [verifier, now + 600]
    request.session['oidc_pending'] = pending

    authorize_url = (
        settings.KEYCLOAK_PUBLIC_BASE_URL.rstrip('/') + _realm_path('auth')
    )
    query = urlencode(
        {
            'client_id': settings.KEYCLOAK_CLIENT_ID,
            'redirect_uri': _callback_url(),
            'response_type': 'code',
            'scope': 'openid profile email',
            'state': state,
            'code_challenge': challenge,
            'code_challenge_method': 'S256',
        }
    )
    return RedirectResponse(f'{authorize_url}?{query}', status_code=303)


@router.get('/audit/auth/callback', include_in_schema=False)
async def finish_keycloak_login(
    request: Request,
    code: str | None = None,
    state: str | None = None,
    error: str | None = None,
) -> Response:
    if error:
        safe_error = (
            error if re.fullmatch(r'[A-Za-z0-9_.-]{1,64}', error) else 'oidc_error'
        )
        logger.warning('Keycloak recusou o fluxo OIDC: error=%s', safe_error)
        raise HTTPException(
            status_code=401,
            detail=f'O Keycloak recusou a autenticação ({safe_error}).',
        )
    if not code:
        logger.warning('Callback OIDC recebido sem authorization code.')
        raise HTTPException(
            status_code=401,
            detail='O Keycloak retornou sem o código de autorização.',
        )
    if not state:
        logger.warning('Callback OIDC recebido sem state.')
        raise HTTPException(
            status_code=401, detail='O callback do Keycloak veio sem state.'
        )
    pending = request.session.get('oidc_pending', {}).copy()
    attempt = pending.pop(state, None)
    if not attempt or attempt[1] <= time.time():
        return HTMLResponse(
            'Esta tentativa de login expirou. '
            '<a href="/audit/">Entrar novamente pelo Keycloak</a>.',
            status_code=401,
            headers={'Cache-Control': 'no-store'},
        )
    request.session['oidc_pending'] = pending
    verifier = attempt[0]

    internal_base = settings.KEYCLOAK_INTERNAL_BASE_URL.rstrip('/')
    token_url = internal_base + _realm_path('token')
    userinfo_url = internal_base + _realm_path('userinfo')
    request_stage = 'token_exchange'

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            token_response = await client.post(
                token_url,
                data={
                    'grant_type': 'authorization_code',
                    'client_id': settings.KEYCLOAK_CLIENT_ID,
                    'code': code,
                    'redirect_uri': _callback_url(),
                    'code_verifier': verifier,
                },
            )
            token_response.raise_for_status()
            token = token_response.json()
            if not isinstance(token, dict):
                raise HTTPException(
                    status_code=401, detail='Resposta OIDC inválida.'
                )
            access_token = token.get('access_token')
            token_type = token.get('token_type')
            if (
                not isinstance(access_token, str)
                or not access_token
                or not isinstance(token_type, str)
                or token_type.lower() != 'bearer'
            ):
                raise HTTPException(status_code=401, detail='Resposta OIDC inválida.')

            request_stage = 'userinfo'
            userinfo_response = await client.get(
                userinfo_url,
                headers={'Authorization': f'Bearer {access_token}'},
            )
            userinfo_response.raise_for_status()
            userinfo = userinfo_response.json()
    except HTTPException:
        raise
    except httpx.HTTPStatusError as exc:
        try:
            body = exc.response.json()
            oauth_error = body.get('error') if isinstance(body, dict) else None
        except ValueError:
            oauth_error = None
        logger.warning(
            'Falha HTTP na integração OIDC: etapa=%s status=%s oauth_error=%s',
            request_stage,
            exc.response.status_code,
            oauth_error or 'indisponível',
        )
        raise HTTPException(
            status_code=502, detail='Não foi possível validar o login no Keycloak.'
        ) from exc
    except httpx.RequestError as exc:
        logger.warning(
            'Falha de conexão com o Keycloak: etapa=%s tipo=%s',
            request_stage,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=502, detail='Não foi possível validar o login no Keycloak.'
        ) from exc

    if not isinstance(userinfo, dict):
        raise HTTPException(status_code=401, detail='Resposta OIDC inválida.')

    roles = userinfo.get('roles', [])
    if not isinstance(roles, list) or settings.KEYCLOAK_ADMIN_ROLE not in roles:
        request.session.clear()
        raise HTTPException(
            status_code=403,
            detail='Acesso ao painel restrito à role ADMIN.',
        )

    expires_in = token.get('expires_in', settings.SESSION_TTL_SECONDS)
    try:
        session_ttl = max(1, min(int(expires_in), settings.SESSION_TTL_SECONDS))
    except (TypeError, ValueError):
        session_ttl = settings.SESSION_TTL_SECONDS

    request.session.clear()
    request.session.update(
        {
            'audit_user': {
                'sub': userinfo.get('sub'),
                'username': userinfo.get('preferred_username')
                or userinfo.get('email')
                or 'Administrador',
                'name': userinfo.get('name') or userinfo.get('preferred_username'),
                'roles': roles,
                'expires_at': int(time.time()) + session_ttl,
            }
        }
    )
    return RedirectResponse('/audit/audit-log/list', status_code=303)
