"""Reads and writes the data formats of SCPI-99 and IEEE 488.2."""

import math
import re
import struct
from typing import NamedTuple

_BASES = {"#H": 16, "#Q": 8, "#B": 2}
# The numbers that SCPI uses for values that are not numbers (SCPI-99, chapter 7.2.1)
_SPECIAL_NUMBERS = {9.9e37: math.inf, -9.9e37: -math.inf, 9.91e37: math.nan}
_MAX_BLOCK_LENGTH = 999_999_999
_ERROR = re.compile(r'([+-]?\d+)(?:\s*,\s*"?(.*?)"?)?', re.DOTALL)


class ErrorEntry(NamedTuple):
    """An entry of the error queue."""

    code: int
    """Negative for the errors that SCPI defines, positive for those of the instrument."""
    text: str


def parse_number(text: str) -> float:
    """Return the number in an answer, such as 1.5E-3, #H1F or 9.91E37 (not a number)."""
    text = text.strip().upper()
    if base := _BASES.get(text[:2]):
        return int(text[2:], base)
    if text == "NINF":
        return -math.inf
    number = float(text)
    return _SPECIAL_NUMBERS.get(number, number)


def parse_numbers(answer: bytes, data_format: str | None = None) -> list[float]:
    """Return the numbers in a list with commas, or in a block of binary data.

    The format is one of the module struct for a single number.
    """
    if data_format is None:
        return [parse_number(text) for text in answer.decode("latin-1").split(",")]
    try:
        return [number for (number,) in struct.iter_unpack(data_format, parse_block(answer))]
    except struct.error as error:
        raise ValueError(f"The data does not have the format {data_format}: {error}") from None


def parse_block(answer: bytes) -> bytes:
    """Return the data in a block, such as Hello in #15Hello."""
    if answer[:2] == b"#0":
        # Such a block ends where the answer ends
        return answer[2:]
    if answer[:1] == b"#" and answer[1:2].isdigit():
        start = 2 + int(answer[1:2])
        if answer[2:start].isdigit() and len(answer) == start + int(answer[2:start]):
            return answer[start:]
    raise ValueError(f"This is not a block of binary data: {answer[:20]!r}")


def create_block(data: bytes) -> bytes:
    """Return the data as a block, to send it as a parameter of a command."""
    if len(data) > _MAX_BLOCK_LENGTH:
        raise ValueError(f"A block can have {_MAX_BLOCK_LENGTH} bytes at most")
    length = str(len(data))
    return f"#{len(length)}{length}".encode() + data


def parse_error(answer: str) -> ErrorEntry:
    """Return the error in an answer such as -113,"Undefined header"."""
    match = _ERROR.fullmatch(answer)
    if match is None:
        raise ValueError(f"This is not an entry of the error queue: {answer!r}")
    return ErrorEntry(int(match[1]), (match[2] or "").replace('""', '"'))
