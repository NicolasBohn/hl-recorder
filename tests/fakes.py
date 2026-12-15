"""A scripted stand-in for a WebSocket connection - no network involved."""

from __future__ import annotations

import asyncio
import json


class FakeSocket:
    def __init__(self, script: list):
        self.script = [json.dumps(x) if isinstance(x, dict) else x for x in script]
        self.sent: list[dict] = []
        self.closed = False

    async def send(self, message: str) -> None:
        self.sent.append(json.loads(message))

    async def recv(self) -> str:
        if not self.script:
            await asyncio.Event().wait()  # silent connection: block forever
        item = self.script.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    async def close(self) -> None:
        self.closed = True


class FakeConnector:
    """Hands out the given sockets (or raises the given exceptions) one per connect call."""

    def __init__(self, *items):
        self.items = list(items)
        self.calls = 0

    async def __call__(self, url: str) -> FakeSocket:
        self.calls += 1
        if not self.items:
            await asyncio.Event().wait()
        item = self.items.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item


async def run_until(task_factory, condition, timeout: float = 2.0) -> None:
    task = asyncio.create_task(task_factory())
    try:
        async with asyncio.timeout(timeout):
            while not condition():
                await asyncio.sleep(0.005)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
