"""A HiSLIP device that does what lxi-host never does. Each test tells it what to send."""

import asyncio
from collections.abc import AsyncGenerator, Callable, Coroutine
from contextlib import asynccontextmanager

from servers import HOST

from lxi_client.hislip.messages import Channel, Message, MessageType

FIRST_ID = 0xFFFFFF00
_VERSION = 0x0200
_SESSION = 7


class FakeHislip:
    """The device side of both channels, once the client is connected."""

    def __init__(self, synchronous: Channel, asynchronous: Channel) -> None:
        self.synchronous = synchronous
        self.asynchronous = asynchronous

    async def expect(self, text: bytes) -> int:
        """Wait for this message from the client. Return its number."""
        message = await self.synchronous.receive()
        assert (message.type, message.payload) == (MessageType.DATA_END, text)
        return message.parameter

    def answer(self, message_id: int, text: bytes) -> None:
        self.synchronous.write(Message(MessageType.DATA_END, 0, message_id, text))


@asynccontextmanager
async def fake_hislip(
    script: Callable[[FakeHislip], Coroutine[None, None, None]] | None,
    *,
    control_code: int = 0,
    prepare: Callable[[Channel, Channel], Coroutine[None, None, None]] | None = None,
    max_part: int = 1 << 20,
) -> AsyncGenerator[int]:
    """Start a device for one client. It runs the script once the client is connected.

    What is in prepare happens before that, directly after the initialization. Without a script, the
    client is never connected.

    Yields the port. An error in the script, such as a failed assertion, is raised at the end.
    """
    channels: asyncio.Queue[Channel] = asyncio.Queue()

    async def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await channels.put(Channel(reader, writer))

    async def serve() -> None:
        synchronous = await channels.get()
        await synchronous.receive()
        synchronous.write(
            Message(MessageType.INITIALIZE_RESPONSE, control_code, _VERSION << 16 | _SESSION)
        )
        asynchronous = await channels.get()
        assert (await asynchronous.receive()).parameter == _SESSION
        asynchronous.write(Message(MessageType.ASYNC_INITIALIZE_RESPONSE, 1))
        if prepare is not None:
            await prepare(synchronous, asynchronous)
        if script is None:
            return
        await asynchronous.receive()
        size = (max_part + 16).to_bytes(8, "big")
        asynchronous.write(Message(MessageType.ASYNC_MAXIMUM_MESSAGE_SIZE_RESPONSE, payload=size))
        await script(FakeHislip(synchronous, asynchronous))

    server = await asyncio.start_server(accept, HOST, 0)
    device = asyncio.create_task(serve())
    try:
        yield server.sockets[0].getsockname()[1]
        async with asyncio.timeout(1):
            await device
    finally:
        device.cancel()
        server.close()
        server.abort_clients()
        await server.wait_closed()
