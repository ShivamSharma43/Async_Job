"""
Connection manager mapping job_id -> set of active WebSocket connections.

Multiple clients can watch the same job. Broadcasts are best-effort:
dead/disconnected sockets are pruned silently so a single bad client
never breaks the worker.
"""
import asyncio
from collections import defaultdict

from fastapi import WebSocket


class WebSocketManager:
    def __init__(self) -> None:
        self._connections: dict[str, set[WebSocket]] = defaultdict(set)
        self._lock = asyncio.Lock()

    async def connect(self, job_id: str, websocket: WebSocket) -> None:
        await websocket.accept()
        async with self._lock:
            self._connections[job_id].add(websocket)

    async def disconnect(self, job_id: str, websocket: WebSocket) -> None:
        async with self._lock:
            self._connections[job_id].discard(websocket)
            if not self._connections[job_id]:
                self._connections.pop(job_id, None)

    async def broadcast(self, job_id: str, message: dict) -> None:
        """Send a JSON message to all sockets watching this job."""
        async with self._lock:
            sockets = list(self._connections.get(job_id, set()))

        dead: list[WebSocket] = []
        for ws in sockets:
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)

        if dead:
            async with self._lock:
                for ws in dead:
                    self._connections[job_id].discard(ws)


# Singleton manager shared across app + workers
ws_manager = WebSocketManager()