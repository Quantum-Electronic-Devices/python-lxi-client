"""Tasks that don't stop if the one who waits for them is cancelled."""

import asyncio
from collections.abc import Callable, Coroutine
from types import TracebackType
from typing import Self


class Background:
    """For things that are sent already, so that their answers still come.

    The end of the block waits for the tasks, so the connection has to be closed before.
    """

    def __init__(self) -> None:
        self._tasks: set[asyncio.Task[object]] = set()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        error_type: type[BaseException] | None,
        error: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def start[T](self, coroutine: Coroutine[None, None, T]) -> asyncio.Task[T]:
        """Wait for the task with asyncio.shield()."""
        task = asyncio.create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._finish)
        return task

    async def run[T](
        self, lock: asyncio.Lock, function: Callable[[], Coroutine[None, None, T]]
    ) -> T:
        """Call the function once the lock is free, and keep the lock until it ends."""
        await lock.acquire()
        task = self.start(function())
        task.add_done_callback(lambda _: lock.release())
        return await asyncio.shield(task)

    def _finish(self, task: asyncio.Task[object]) -> None:
        self._tasks.discard(task)
        if not task.cancelled():
            # Otherwise, Python complains if nobody has waited for an error
            task.exception()
