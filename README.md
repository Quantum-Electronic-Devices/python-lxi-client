[![Tests](https://github.com/Quantum-Electronic-Devices/python-lxi-client/actions/workflows/tests.yml/badge.svg?branch=master)](https://github.com/Quantum-Electronic-Devices/python-lxi-client/actions/workflows/tests.yml)
[![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Quantum-Electronic-Devices/python-lxi-client/python-coverage-comment-action-data/endpoint.json)](https://github.com/Quantum-Electronic-Devices/python-lxi-client/tree/python-coverage-comment-action-data)
[![Python version](https://img.shields.io/python/required-version-toml?tomlFilePath=https://raw.githubusercontent.com/Quantum-Electronic-Devices/python-lxi-client/master/pyproject.toml)](pyproject.toml)
[![License: GPL v3 or later](https://img.shields.io/badge/License-GPL%20v3%2B-blue.svg)](LICENSE)
[![Code style: Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)

# python-lxi-client

An asyncio client for LXI instruments. It is at an early stage and can't connect to an instrument yet.

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->

## Contents

- [Installation](#installation)
- [Development](#development)
- [Licence](#licence)

<!-- END doctoc -->

## Installation

Python 3.13 or newer:

    python -m pip install git+https://github.com/Quantum-Electronic-Devices/python-lxi-client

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

    uv pip compile pyproject.toml --group build --group lint --group test --universal --python-version 3.13 --generate-hashes --upgrade -o requirements-dev.txt

## Licence

GPL-3.0-or-later, see [LICENSE](LICENSE).
