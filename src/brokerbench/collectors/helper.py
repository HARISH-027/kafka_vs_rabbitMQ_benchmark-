"""Client for the host helper (see helper/labd.py)."""

from __future__ import annotations

from typing import Any

import httpx

from brokerbench.core.models import Broker, Mode

SOCKET = "/run/brokerbench/helper.sock"


class HelperError(RuntimeError):
    """The host helper is missing or refused an action."""


class HelperClient:
    def __init__(self) -> None:
        transport = httpx.AsyncHTTPTransport(uds=SOCKET)
        self._http = httpx.AsyncClient(transport=transport, base_url="http://helper", timeout=100)

    async def _call(self, method: str, path: str) -> dict[str, Any]:
        try:
            response = await self._http.request(method, path)
        except httpx.HTTPError as error:
            raise HelperError(
                "The host helper is not running. Start it with: scripts/lab.sh up"
            ) from error
        body = response.json()
        if response.is_error:
            raise HelperError(body.get("error", "helper failed"))
        return body

    async def sample(self) -> dict[str, Any]:
        return await self._call("GET", "/sample")

    async def info(self) -> dict[str, Any]:
        return await self._call("GET", "/info")

    async def broker(self, verb: str, broker: Broker) -> None:
        await self._call("POST", f"/broker/{verb}/{broker}")

    async def profile(self, mode: Mode) -> None:
        await self._call("POST", f"/profile/{mode}")
