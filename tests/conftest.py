import asyncio
import math
from collections.abc import AsyncIterator

import pytest
import trustme
from lxi_host.hislip import HislipServer
from lxi_host.scpi import Block, Context, Identity, Instrument, Questionable
from lxi_host.vxi11 import Vxi11Server
from servers import HOST, Files, running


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

    @instrument.command("TRACe?")
    async def get_trace(context: Context) -> str | bytes:
        return context.format.encode([1.5, -2, 1e-3, math.inf])

    @instrument.command("USER?")
    async def get_user(context: Context) -> str:
        return str(context.user)

    return instrument


@pytest.fixture
async def hislip_port(instrument: Instrument) -> AsyncIterator[int]:
    """The port where the instrument uses HiSLIP."""
    async with running(HislipServer({"hislip0": instrument}, HOST, 0)) as port:
        yield port


@pytest.fixture(scope="session")
def files(tmp_path_factory: pytest.TempPathFactory) -> Files:
    folder = tmp_path_factory.mktemp("certificates")
    authority = trustme.CA()
    device = authority.issue_cert(HOST)
    client = authority.issue_cert("client.local", common_name="alice")
    files = Files(*(folder / name for name in Files._fields))
    authority.cert_pem.write_to_path(files.authority)
    device.cert_chain_pems[0].write_to_path(files.device)
    device.private_key_pem.write_to_path(files.device_key)
    client.cert_chain_pems[0].write_to_path(files.client)
    client.private_key_pem.write_to_path(files.client_key)
    return files


@pytest.fixture
async def vxi11_port(instrument: Instrument) -> AsyncIterator[int]:
    """The port where the instrument uses VXI-11, without a port mapper."""
    server = Vxi11Server({"inst0": instrument}, HOST, 0, port_mapper_port=None)
    async with running(server) as port:
        yield port
