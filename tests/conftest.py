import asyncio

import pytest
from lxi_host.scpi import Block, Context, Identity, Instrument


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

    return instrument
