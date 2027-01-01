import asyncio
from collections.abc import AsyncIterator

import pytest
from lxi_host.hislip import HislipServer
from lxi_host.scpi import Block, Context, Identity, Instrument, Questionable


@pytest.fixture
def instrument() -> Instrument:
    """An instrument that the tests can connect to, with one of the servers of lxi-host."""
    instrument = Instrument(Identity("Maker", "Model 1", serial_number="42", firmware="1.0"))

    @instrument.command("ECHO:DATA?", Block())
    async def echo_data(context: Context, data: bytes) -> bytes:
        return data

    @instrument.command("WAIT?")
    async def wait(context: Context) -> str:
        await asyncio.sleep(0.2)
        return "late"

    @instrument.command("*TRG")
    async def trigger(context: Context) -> None:
        instrument.questionable.set(Questionable.VOLTAGE, True)

    return instrument


@pytest.fixture
async def hislip_port(instrument: Instrument) -> AsyncIterator[int]:
    """The port where the instrument uses HiSLIP."""
    server = HislipServer({"hislip0": instrument}, "127.0.0.1", 0)
    await server.start()
    yield server.port
    await server.close()
