"""Session check. Loopback alone is not authentication on a shared server."""

from __future__ import annotations

import hashlib
import hmac
import os
from urllib.parse import urlsplit

from fastapi import HTTPException, Request, Response
from starlette.requests import HTTPConnection

COOKIE = "brokerbench_session"


def _session_value() -> str:
    """The cookie is derived from the token, so the token itself is never stored in it."""
    return hmac.new(os.environ["BB_TOKEN"].encode(), b"session-v1", hashlib.sha256).hexdigest()


def sign_in(response: Response, token: str) -> None:
    if not hmac.compare_digest(token.encode(), os.environ["BB_TOKEN"].encode()):
        raise HTTPException(401, "Wrong access code")
    response.set_cookie(
        COOKIE, _session_value(), httponly=True, samesite="strict", max_age=7 * 86400
    )


def is_signed_in(connection: HTTPConnection) -> bool:
    return hmac.compare_digest(connection.cookies.get(COOKIE, ""), _session_value())


def same_origin(connection: HTTPConnection) -> bool:
    """Browsers always send Origin on WebSockets and on POST; it must match our own host."""
    origin = connection.headers.get("origin")
    return origin is None or urlsplit(origin).netloc == connection.headers.get("host")


def require_session(request: Request) -> None:
    if not is_signed_in(request):
        raise HTTPException(401, "Sign in first")
    if request.method not in ("GET", "HEAD") and not same_origin(request):
        raise HTTPException(403, "Request came from another site")
