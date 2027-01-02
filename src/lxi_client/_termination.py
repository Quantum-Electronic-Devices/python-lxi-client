"""What marks the end of messages and answers."""


class Termination:
    """Adds the end to messages, and removes it from answers."""

    def __init__(self, write: str, read: str) -> None:
        """Raises a ValueError if the end of an answer could not be found."""
        if not read:
            raise ValueError("The read termination is empty")
        if read[-1] in read[:-1]:
            raise ValueError(f"The last character of {read!r} is in it twice")
        self._write = write.encode("latin-1")
        self._read = read.encode("latin-1")
        self.last = self._read[-1:]
        """The character that ends an answer."""

    def encode(self, message: str | bytes) -> bytes:
        """Return what to send for a message."""
        if isinstance(message, str):
            message = message.rstrip("\r\n").encode("latin-1")
        return message + self._write

    def remove(self, answer: bytes) -> bytes:
        """Return the answer without its end. Its last character alone is an end too."""
        if answer.endswith(self._read):
            return answer.removesuffix(self._read)
        return answer.removesuffix(self.last)
