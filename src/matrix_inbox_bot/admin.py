"""Synapse Admin API access (force-join, plan.md section 11)."""

from __future__ import annotations

import aiohttp
from mautrix.types import RoomID, UserID


class SynapseAdminError(Exception):
    pass


class SynapseAdmin:
    def __init__(self, base_url: str, access_token: str) -> None:
        self._base_url = base_url.rstrip("/")
        self._headers = {"Authorization": f"Bearer {access_token}"}
        self._session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(headers=self._headers)

    async def stop(self) -> None:
        if self._session:
            await self._session.close()
            self._session = None

    async def force_join(self, user_id: UserID, room_id: RoomID) -> None:
        """Join a local user to a room the bot admin is in (no invite step)."""
        if self._session is None:
            raise SynapseAdminError("SynapseAdmin.start() not called")
        url = f"{self._base_url}/_synapse/admin/v1/join/{room_id}"
        async with self._session.post(url, json={"user_id": user_id}) as resp:
            if resp.status != 200:
                body = await resp.text()
                raise SynapseAdminError(
                    f"Force-join of {user_id} into {room_id} failed: {resp.status} {body}"
                )
