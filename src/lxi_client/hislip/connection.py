"""A HiSLIP client."""

import asyncio
import contextlib
import logging
from collections import deque
from collections.abc import AsyncGenerator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import NamedTuple, override

from .._background import Background
from .._streams import limit_connecting, open_stream
from .._termination import Termination
from ..addresses import HISLIP_PORT
from ..connection import DeviceError, InstrumentConnection
from ..tls import Tls
from .login import Login, LoginError, choose_mechanism
from .messages import HEADER_SIZE, Channel, Message, MessageType

# Major and minor version
_PROTOCOL_VERSION = 0x0200
# Two letters for the manufacturer of the client. These belong to nobody.
_VENDOR = int.from_bytes(b"XX")
# The control code of the messages that tell the mode of the connection
_OVERLAPPED = 1
_ENCRYPTION_IS_REQUIRED = 0b110
# The control code of AsyncInitializeResponse
_CAN_ENCRYPT = 1
# The control code of AsyncStartTLSResponse
_TLS_SUCCESS = 1
# The control code of AuthenticationResult
_LOGIN_SUCCESS = 1
# The control codes of AsyncRemoteLocalControl
_LOCAL = 2
_REMOTE = 3
_REMOTE_WITH_LOCKED_PANEL = 5
# The control codes of AsyncLock and AsyncLockResponse
_RELEASE = 0
_REQUEST = 1
_LOCK_FAILED = 0
_LOCK_SUCCESS = 1
_MAX_LOCK_TIMEOUT = 0xFFFFFFFF

_FIRST_ID = 0xFFFFFF00
# Stands for the last message before the first one
_BEFORE_FIRST_ID = _FIRST_ID - 2
# The device may use it for all parts of an answer but the last one
_UNKNOWN_ID = 0xFFFFFFFF
# The longest part of an answer that the device may send at once
_MAX_PART = 1 << 20

_logger = logging.getLogger(__name__)


@asynccontextmanager
async def connect_hislip(
    host: str,
    sub_address: str = "hislip0",
    port: int = HISLIP_PORT,
    *,
    tls: Tls | None = None,
    login: Login | None = None,
    write_termination: str = "\n",
    read_termination: str = "\n",
    connect_timeout: float = 10,
) -> AsyncGenerator["HislipConnection"]:
    """Connect to an instrument, and close the connection at the end of the block.

    With tls or a login, the connection is encrypted or fails. Without them, this only happens if
    the device requires it. If there is no tls, the certificate of the device has to be signed by an
    authority that the computer trusts.

    The write termination is added to each message, and the read termination is removed from each
    answer. The protocol marks their end too, so most instruments don't need another one.

    Raises a ValueError if the read termination is empty or has its last character twice, an OSError
    if the connection is not possible, or a TimeoutError after this number of seconds.
    """
    termination = Termination(write_termination, read_termination)
    async with AsyncExitStack() as stack:
        async with limit_connecting(host, port, connect_timeout):
            synchronous = Channel(*await stack.enter_async_context(open_stream(host, port)))
            initialization = await synchronous.ask(
                Message(
                    MessageType.INITIALIZE,
                    parameter=_PROTOCOL_VERSION << 16 | _VENDOR,
                    payload=sub_address.encode("ascii"),
                ),
                MessageType.INITIALIZE_RESPONSE,
            )
            is_required = bool(initialization.control_code & _ENCRYPTION_IS_REQUIRED)
            if tls is None and (is_required or login is not None):
                tls = Tls()
            asynchronous = Channel(*await stack.enter_async_context(open_stream(host, port)))
            response = await asynchronous.ask(
                Message(MessageType.ASYNC_INITIALIZE, parameter=initialization.parameter & 0xFFFF),
                MessageType.ASYNC_INITIALIZE_RESPONSE,
            )
            if tls is not None:
                if not response.control_code & _CAN_ENCRYPT:
                    raise ConnectionRefusedError("The device can't encrypt the connection")
                await _encrypt(synchronous, asynchronous, host, tls)
                await _log_in(synchronous, login, has_certificate=tls.certificate is not None)
            response = await asynchronous.ask(
                Message(
                    MessageType.ASYNC_MAXIMUM_MESSAGE_SIZE, payload=_MAX_PART.to_bytes(8, "big")
                ),
                MessageType.ASYNC_MAXIMUM_MESSAGE_SIZE_RESPONSE,
            )
            # Whether the size includes the header is not clear, so assume the worse case
            max_part = max(int.from_bytes(response.payload, "big") - HEADER_SIZE, 1)
            connection = HislipConnection(synchronous, asynchronous, max_part, termination)
            await stack.enter_async_context(connection.run())
            if initialization.control_code & _OVERLAPPED:
                # Only a device clear can change the mode
                await connection.clear()
        yield connection


async def _encrypt(synchronous: Channel, asynchronous: Channel, host: str, tls: Tls) -> None:
    """Encrypt both channels, one after the other. Nothing else may have been sent before."""
    context = tls.create_context()
    request = Message(
        MessageType.ASYNC_START_TLS,
        # The numbers of the last messages that were sent and received
        parameter=_BEFORE_FIRST_ID,
        payload=_BEFORE_FIRST_ID.to_bytes(4, "big"),
    )
    response = await asynchronous.ask(request, MessageType.ASYNC_START_TLS_RESPONSE)
    if response.control_code != _TLS_SUCCESS:
        raise ConnectionRefusedError("The device can't encrypt the connection now")
    await asynchronous.start_tls(context, host, tls)
    synchronous.write(Message(MessageType.START_TLS))
    await synchronous.start_tls(context, host, tls)


async def _log_in(channel: Channel, login: Login | None, *, has_certificate: bool) -> None:
    """Log in with the best way that the device offers. Raises a LoginError if it refuses."""
    response = await channel.ask(
        Message(MessageType.GET_SASL_MECHANISM_LIST), MessageType.GET_SASL_MECHANISM_LIST_RESPONSE
    )
    names = response.payload.decode("latin-1").split()
    mechanism = choose_mechanism(names, login, channel.certificate, has_certificate=has_certificate)
    if mechanism is None:
        # If the device needs a login, it says so later
        return
    channel.write(Message(MessageType.AUTHENTICATION_START, payload=mechanism.name.encode()))
    question = b""
    while True:
        answer = await channel.ask(
            Message(MessageType.AUTHENTICATION_EXCHANGE, payload=await mechanism.answer(question)),
            MessageType.AUTHENTICATION_EXCHANGE,
            MessageType.AUTHENTICATION_RESULT,
        )
        if answer.type == MessageType.AUTHENTICATION_RESULT:
            break
        question = answer.payload
    if answer.control_code != _LOGIN_SUCCESS:
        raise LoginError(f"The device refuses the login: {answer.text}")
    mechanism.check(answer.payload)


class _Request(NamedTuple):
    """Something that waits for an answer on the asynchronous channel."""

    answer_type: MessageType
    answer: asyncio.Future[Message]

    def is_for_lock(self) -> bool:
        return self.answer_type == MessageType.ASYNC_LOCK_RESPONSE

    def fail(self, error: Exception) -> None:
        # If it is done, it was cancelled
        if not self.answer.done():
            self.answer.set_exception(error)


class HislipConnection(InstrumentConnection):
    """A connection from connect_hislip().

    The next message drops an answer that nobody has read, for example because the query was
    cancelled by a timeout. The device reports that as the error -410, "Query INTERRUPTED".
    """

    # A task reads each of the channels. So answers that nobody waits for any more don't get in the
    # way, and a lost connection is noticed at once.
    #
    # Most devices use the synchronized mode, in which each answer has the number of its query.
    # Those that only have the overlapped mode number their answers on their own. The connection
    # still sends one query after the other then, but it can't recognize an old answer.

    def __init__(
        self,
        synchronous: Channel,
        asynchronous: Channel,
        max_part: int,
        termination: Termination,
    ) -> None:
        self._synchronous = synchronous
        self._asynchronous = asynchronous
        self._max_part = max_part
        self._termination = termination
        self._closed_because = ""
        """Empty while the connection is open."""

        # Each message needs the channel for itself until its answer has arrived
        self._exchange = asyncio.Lock()
        self._next_id = _FIRST_ID
        self._last_id = _BEFORE_FIRST_ID
        self._answer: asyncio.Future[bytes] | None = None
        self._answer_parts = bytearray()
        self._early_answer: bytes | None = None
        """An answer that arrived while nobody was waiting for one."""
        self._has_new_answer = False
        """Whether the device doesn't know yet that the last answer has arrived."""

        # If the device has dropped an answer, it says so on both channels
        self._interruptions = 0
        """How many of these messages are missing on the asynchronous channel."""
        self._may_send = asyncio.Event()
        self._may_send.set()

        self._is_overlapped = False
        self._last_answer_id = _BEFORE_FIRST_ID
        """The number of the last answer in the overlapped mode."""
        self._has_lost_answer = False
        """Whether an answer can still come in the overlapped mode that nobody waits for."""
        self._clearing: asyncio.Task[None] | None = None
        self._clear_acknowledgement: asyncio.Future[Message] | None = None

        self._requests: deque[_Request] = deque()
        """What waits for an answer on the asynchronous channel, oldest first."""
        self._service_requests: asyncio.Queue[int] = asyncio.Queue()
        self._lock_exchange = asyncio.Lock()
        self._background = Background()

    @asynccontextmanager
    async def run(self) -> AsyncGenerator[None]:
        """Receive messages until the end of the block."""
        async with self._background:
            tasks = [
                self._background.start(self._receive_from(channel))
                for channel in (self._synchronous, self._asynchronous)
            ]
            try:
                yield
            finally:
                self._end("The connection is closed")
                for task in tasks:
                    task.cancel()

    @override
    async def write(self, message: str | bytes) -> None:
        async with self._exchange:
            await self._send(self._termination.encode(message))
            await self._synchronous.drain()

    @override
    async def query_bytes(self, message: str | bytes) -> bytes:
        async with self._exchange:
            await self._send(self._termination.encode(message))
            return await self._wait_for_answer()

    @override
    async def read_bytes(self) -> bytes:
        async with self._exchange:
            self._check_open()
            return await self._wait_for_answer()

    async def _wait_for_answer(self) -> bytes:
        answer, self._early_answer = self._early_answer, None
        if answer is None:
            self._answer = asyncio.get_running_loop().create_future()
            try:
                answer = await self._answer
            except asyncio.CancelledError:
                self._has_lost_answer = self._is_overlapped
                raise
            finally:
                self._answer = None
        self._has_new_answer = True
        return self._termination.remove(answer)

    @override
    async def trigger(self) -> None:
        async with self._exchange:
            await self._wait_for_turn()
            self._send_part(MessageType.TRIGGER, b"")
            await self._synchronous.drain()

    @override
    async def read_status(self) -> int:
        last_id = self._last_answer_id if self._is_overlapped else self._last_id
        message = Message(MessageType.ASYNC_STATUS_QUERY, self._take_delivered(), last_id)
        return (await self._request(message, MessageType.ASYNC_STATUS_RESPONSE)).control_code

    @override
    async def wait_for_service_request(self) -> int:
        self._check_open()
        try:
            status = await self._service_requests.get()
        except asyncio.QueueShutDown:
            raise ConnectionAbortedError(self._closed_because) from None
        # The device sends no further request before it was asked for its status
        await self.read_status()
        return status

    @override
    @asynccontextmanager
    async def lock(self, *, shared_key: str = "", max_wait: float = 10) -> AsyncGenerator[None]:
        """Keep other clients away from the instrument until the end of the block.

        With a key, all clients that use the same key can have the lock at the same time. One of
        them can also get the lock without a key, which keeps out the others.

        Raises a TimeoutError if another client still has the lock after this number of seconds.
        The tasks that share this connection share its lock too. Raises a DeviceError if the
        connection has the lock already.
        """
        timeout = int(min(max_wait * 1000, _MAX_LOCK_TIMEOUT))
        message = Message(MessageType.ASYNC_LOCK, _REQUEST, timeout, shared_key.encode("ascii"))
        request = self._background.start(self._change_lock(message))
        try:
            result = await asyncio.shield(request)
        except asyncio.CancelledError:
            # The device can still give the lock to this connection
            self._background.start(self._release_late(request))
            raise
        if result == _LOCK_FAILED:
            raise TimeoutError("Another client has locked the instrument")
        if result != _LOCK_SUCCESS:
            raise DeviceError("The connection has this lock already")
        try:
            yield
        finally:
            await asyncio.shield(self._background.start(self._release()))

    async def _release_late(self, request: asyncio.Task[int]) -> None:
        if await request == _LOCK_SUCCESS:
            await self._release()

    async def _release(self) -> None:
        # The lock is gone too if the connection is lost or the device was cleared
        with contextlib.suppress(OSError, DeviceError):
            # The device waits until it has carried out the last message
            await self._change_lock(Message(MessageType.ASYNC_LOCK, _RELEASE, self._last_id))

    async def _change_lock(self, message: Message) -> int:
        async with self._lock_exchange:
            return (await self._request(message, MessageType.ASYNC_LOCK_RESPONSE)).control_code

    @override
    async def go_to_remote(self, *, lock_panel: bool = False) -> None:
        await self._control_panel(_REMOTE_WITH_LOCKED_PANEL if lock_panel else _REMOTE)

    @override
    async def go_to_local(self) -> None:
        await self._control_panel(_LOCAL)

    async def _control_panel(self, code: int) -> None:
        message = Message(MessageType.ASYNC_REMOTE_LOCAL_CONTROL, code, self._last_id)
        await self._request(message, MessageType.ASYNC_REMOTE_LOCAL_RESPONSE)

    @override
    async def clear(self) -> None:
        self._check_open()
        if self._clearing is None or self._clearing.done():
            self._clearing = self._background.start(self._clear())
        await asyncio.shield(self._clearing)

    async def _clear(self) -> None:
        self._may_send.clear()
        if self._answer is not None and not self._answer.done():
            self._answer.set_exception(DeviceError("The device was cleared"))
        try:
            await self._request(
                Message(MessageType.ASYNC_DEVICE_CLEAR), MessageType.ASYNC_DEVICE_CLEAR_ACKNOWLEDGE
            )
            self._clear_acknowledgement = asyncio.get_running_loop().create_future()
            # The control code 0 asks for the synchronized mode, but the device decides
            self._synchronous.write(Message(MessageType.DEVICE_CLEAR_COMPLETE))
            acknowledgement = await self._clear_acknowledgement
            self._is_overlapped = bool(acknowledgement.control_code & _OVERLAPPED)
            self._next_id = _FIRST_ID
            self._last_id = self._last_answer_id = _BEFORE_FIRST_ID
            self._has_new_answer = self._has_lost_answer = False
            self._drop_answer()
            self._interruptions = 0
        finally:
            self._clear_acknowledgement = None
            self._may_send.set()

    async def _request(self, message: Message, answer_type: MessageType) -> Message:
        """Send a message on the asynchronous channel and return its answer."""
        self._check_open()
        answer: asyncio.Future[Message] = asyncio.get_running_loop().create_future()
        # It stays there if this is cancelled, because the answer still comes
        self._requests.append(_Request(answer_type, answer))
        self._asynchronous.write(message)
        return await answer

    async def _wait_for_turn(self) -> None:
        """Wait until the next message can be sent on the synchronous channel."""
        self._check_open()
        if self._has_lost_answer:
            await self.clear()
        await self._may_send.wait()
        self._check_open()
        self._drop_answer()

    def _drop_answer(self) -> None:
        self._answer_parts.clear()
        self._early_answer = None

    async def _send(self, data: bytes) -> None:
        """Send the whole message. Nothing is sent if this is cancelled."""
        await self._wait_for_turn()
        while True:
            part, data = data[: self._max_part], data[self._max_part :]
            self._send_part(MessageType.DATA if data else MessageType.DATA_END, part)
            if not data:
                return

    def _send_part(self, message_type: MessageType, part: bytes) -> None:
        self._last_id = self._next_id
        self._next_id = (self._next_id + 2) & 0xFFFFFFFF
        message = Message(message_type, self._take_delivered(), self._last_id, part)
        self._synchronous.write(message)

    def _take_delivered(self) -> int:
        """Return 1 once after each answer. It tells the device that the answer has arrived."""
        delivered, self._has_new_answer = self._has_new_answer, False
        return int(delivered)

    def _check_open(self) -> None:
        if self._closed_because:
            raise ConnectionAbortedError(self._closed_because)

    async def _receive_from(self, channel: Channel) -> None:
        handle = (
            self._handle_synchronous if channel is self._synchronous else self._handle_asynchronous
        )
        try:
            while True:
                message = await channel.receive()
                if not handle(message):
                    _logger.warning("Ignored a message of type %s", message.type)
        except OSError as error:
            self._end(str(error))
            self._synchronous.abort()
            self._asynchronous.abort()

    def _handle_synchronous(self, message: Message) -> bool:
        """Return whether the message makes sense."""
        match message.type:
            case MessageType.DATA | MessageType.DATA_END:
                self._receive_answer(message)
            case MessageType.INTERRUPTED:
                self._drop_answer()
                self._count_interruption(1)
            case MessageType.DEVICE_CLEAR_ACKNOWLEDGE if self._clear_acknowledgement is not None:
                self._clear_acknowledgement.set_result(message)
            case MessageType.ERROR if self._answer is not None and not self._answer.done():
                self._answer.set_exception(DeviceError(message.text))
            case MessageType.ERROR:
                _logger.warning("The device reports an error: %s", message.text)
            case _:
                return False
        return True

    def _handle_asynchronous(self, message: Message) -> bool:
        """Return whether the message makes sense."""
        match message.type:
            case MessageType.ASYNC_INTERRUPTED:
                self._count_interruption(-1)
            case MessageType.ASYNC_SERVICE_REQUEST:
                self._service_requests.put_nowait(message.control_code)
            case MessageType.ERROR:
                return self._receive_error(message)
            case _:
                return self._receive_response(message)
        return True

    def _receive_response(self, message: Message) -> bool:
        """Give the message to the one who waits for it. Return False if there is no one."""
        for request in self._requests:
            if message.type == request.answer_type:
                break
        else:
            return False
        if message.type == MessageType.ASYNC_DEVICE_CLEAR_ACKNOWLEDGE:
            # The device drops the requests for locks that came before
            while self._requests[0] is not request:
                self._requests.popleft().fail(DeviceError("The device was cleared"))
        self._requests.remove(request)
        if not request.answer.done():
            request.answer.set_result(message)
        return True

    def _receive_error(self, message: Message) -> bool:
        """The device does not say what the error belongs to. Return False if there is nothing."""
        # Only the answers to the requests for locks can take long
        request = min(self._requests, key=_Request.is_for_lock, default=None)
        if request is None:
            return False
        self._requests.remove(request)
        request.fail(DeviceError(message.text))
        return True

    def _receive_answer(self, message: Message) -> None:
        is_end = message.type == MessageType.DATA_END
        if self._is_overlapped:
            self._last_answer_id = message.parameter
        elif message.parameter != self._last_id and (is_end or message.parameter != _UNKNOWN_ID):
            # It belongs to a query that was cancelled
            self._answer_parts.clear()
            return
        self._answer_parts += message.payload
        if is_end:
            answer = bytes(self._answer_parts)
            self._answer_parts.clear()
            if self._answer is None or self._answer.done():
                self._early_answer = answer
            else:
                self._answer.set_result(answer)

    def _count_interruption(self, difference: int) -> None:
        self._interruptions += difference
        if self._clearing is not None and not self._clearing.done():
            # It decides by itself when the next message can be sent
            return
        if self._interruptions > 0:
            self._may_send.clear()
        else:
            self._may_send.set()

    def _end(self, reason: str) -> None:
        """Let everyone know who waits for something."""
        self._closed_because = self._closed_because or reason
        self._may_send.set()
        self._service_requests.shutdown()
        for request in self._requests:
            request.fail(ConnectionAbortedError(reason))
        for answer in (self._answer, self._clear_acknowledgement):
            if answer is not None and not answer.done():
                answer.set_exception(ConnectionAbortedError(reason))
