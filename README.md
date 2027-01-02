[![Tests](https://github.com/Quantum-Electronic-Devices/python-lxi-client/actions/workflows/tests.yml/badge.svg?branch=master)](https://github.com/Quantum-Electronic-Devices/python-lxi-client/actions/workflows/tests.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Quantum-Electronic-Devices/python-lxi-client/python-coverage-comment-action-data/endpoint.json)](https://github.com/Quantum-Electronic-Devices/python-lxi-client/tree/python-coverage-comment-action-data)
[![Python version](https://img.shields.io/python/required-version-toml?tomlFilePath=https://raw.githubusercontent.com/Quantum-Electronic-Devices/python-lxi-client/master/pyproject.toml)](pyproject.toml)
[![License: GPL v3 or later](https://img.shields.io/badge/License-GPL%20v3%2B-blue.svg)](LICENSE)
[![Code style: Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

# python-lxi-client

An asyncio client for LXI instruments. It supports HiSLIP, VXI-11 and raw SCPI sockets, and is at an
early stage.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->

## Contents

- [Installation](#installation)
- [Usage](#usage)
- [Development](#development)
- [Licence](#licence)

<!-- END doctoc -->

## Installation

Python 3.13 or newer:

    python -m pip install "lxi-client[discovery]"

The extra `discovery` is only for the search for instruments.

## Usage

```python
import asyncio

from lxi_client import connect


async def main():
    async with connect("TCPIP::192.168.1.2::hislip0::INSTR") as device:
        await device.write("SOURce:VOLTage 2")
        async with asyncio.timeout(5):
            print(await device.query("MEASure:VOLTage?"))


asyncio.run(main())
```

The address is the one that VISA uses, and selects the protocol:

- `TCPIP::192.168.1.2::hislip0::INSTR` for HiSLIP
- `TCPIP::192.168.1.2::INSTR` for VXI-11
- `TCPIP::192.168.1.2::5025::SOCKET` for a raw socket

`connect_hislip("192.168.1.2")`, `connect_vxi11("192.168.1.2")` and `connect_socket("192.168.1.2")` do the
same without such an address.
The connection is closed at the end of the `async with` block.

An instrument does not answer a query that it does not understand, so use `asyncio.timeout()`. After a
query was cancelled, for example by a timeout, HiSLIP and VXI-11 drop the old answer. A raw socket
can only send commands then, because the next query could get the old answer. Connect again in this case.

`query()` returns text. `query_bytes()` is for binary data. Both can be used by several tasks at the
same time.

`read()` and `read_bytes()` wait for an answer without sending anything. They are for instruments that send
data on their own, and for starting a measurement now and getting its result later:

```python
await device.write("READ?")
...
print(await device.read())
```

Read the answer before the next message. HiSLIP and VXI-11 drop it otherwise, and with a raw socket, the next
query gets it.

### Termination

Messages and answers end with `\n`. Some instruments need something else:

```python
async with connect(address, write_termination="\r", read_termination="\r\n") as device:
    ...
```

The last character of `read_termination` ends an answer. So with `"\r\n"`, an answer that only has a `\n` is
fine too. HiSLIP and VXI-11 rarely need this, because they mark the end of a message themselves.

### Data of instruments

```python
voltage = await device.query_number("MEASure:VOLTage?")
await device.write("FORMat REAL,32")
trace = await device.query_numbers("TRACe:DATA?", ">f")
image = await device.query_block("HCOPy:SDUMp:DATA?")
await device.write(b"TRACe:DATA " + create_block(data))
await device.check_errors()
```

`">f"` is the format of one number in the module
[struct](https://docs.python.org/3/library/struct.html#format-strings). Without it, the answer is a list
in text form.

Commands don't have an answer. `check_errors()` raises a `ScpiError` if the error queue of the instrument
is not empty.

### Encryption

HiSLIP and raw sockets can be encrypted with TLS:

```python
from pathlib import Path

from lxi_client import Tls, connect

tls = Tls(authority=Path("authority.crt"))
async with connect("TCPIP::device.local::hislip0::INSTR", tls=tls) as device:
    ...
```

With `tls`, the connection is either encrypted or fails. `Tls()` is for a device with a certificate that
the computer trusts already. Many devices create their own certificate. Then compare its SHA-256
fingerprint once, for example in a browser, and use `Tls(fingerprint="12:AB:...")`.

### Login

HiSLIP devices can ask for a user name and a password. They are only sent over an encrypted connection:

```python
from lxi_client import Login, connect

login = Login("user", "password")
async with connect("TCPIP::device.local::hislip0::INSTR", login=login) as device:
    ...
```

Instead of a password, the client can have a certificate. Use `Tls` with `certificate` and `key` then.

### Status and service requests

HiSLIP and VXI-11 can do more than send commands:

```python
async with connect_hislip("192.168.1.2") as device:
    await device.trigger()
    print(await device.read_status())
    await device.clear()  # cancels what the instrument has not done yet

    # Let the instrument tell when its measurement is complete
    await device.write("*ESE 1;*SRE 32;:INITiate;*OPC")
    async for status in device.service_requests():
        ...
```

### Locks

```python
async with connect_hislip("192.168.1.2") as device, device.lock():
    ...  # no other client can use the instrument here
```

With HiSLIP, all clients that use the same `device.lock(shared_key="rack 1")` can have the lock together.

### Discovery

`discover()` searches the network for instruments with mDNS, over IPv4 and IPv6:

```python
from lxi_client import connect
from lxi_client.discovery import discover

async with discover() as devices:
    async for found in devices:
        print(found.name, found.manufacturer, found.model, found.serial_number)
        if found.addresses:
            async with connect(found.addresses[0]) as device:
                ...
```

The search ends after 3 seconds. `discover(duration=None)` never ends.

Older instruments don't support mDNS. `discover_vxi11()` finds those with VXI-11 in the same way, but only
returns their addresses.

## Development

CI tests Linux and Windows.

    python -m pip install --require-hashes --only-binary :all: -r requirements-dev.txt
    python -m pip install --no-deps --no-build-isolation -e .
    pre-commit install
    pytest --cov

`pre-commit install` checks the style and the types before each commit. `pre-commit run --all-files`
does the same for all files, and so does CI.

`requirements-dev.txt` pins every library, with hashes, for development and CI. After a change of the
dependencies in `pyproject.toml`, or to get newer versions, write the file again with
[uv](https://docs.astral.sh/uv/):

    uv pip compile pyproject.toml --extra discovery --group build --group lint --group test --universal --python-version 3.13 --generate-hashes --upgrade -o requirements-dev.txt

### Release

Publish a GitHub release with a new tag, for example `0.1.0`. CI then tests the package and uploads it
to [PyPI](https://pypi.org/project/lxi-client/). The tag is the version. Each commit on `master` goes to
[TestPyPI](https://test.pypi.org/project/lxi-client/) as a development version.

Both need a [trusted publisher](https://docs.pypi.org/trusted-publishers/) for this repository, with the
workflow `publish-pypi.yml` and the environment `pypi`, or `publish-test-pypi.yml` and `testpypi`.

## Licence

GPL-3.0-or-later, see [LICENSE](LICENSE).
