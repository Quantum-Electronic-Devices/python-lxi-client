"""What both ways to search have in common."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable


def find_end(duration: float | None) -> float | None:
    """Return when the search ends, in the time of the event loop."""
    return None if duration is None else asyncio.get_running_loop().time() + duration


async def iterate_until[T](
    end: float | None, find_next: Callable[[], Awaitable[T]]
) -> AsyncGenerator[T]:
    """Return what was found, also afterwards if it is there already."""
    while True:
        try:
            async with asyncio.timeout_at(end):
                found = await find_next()
        except TimeoutError:
            return
        yield found
