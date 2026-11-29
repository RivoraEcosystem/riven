from __future__ import annotations

import asyncio
from collections import deque
from typing import TYPE_CHECKING

from aioquic.quic.connection import (
    stream_is_client_initiated,
    stream_is_unidirectional,
)
from rcp import (
    WebTransportBidirectionalStreamEventType,
    WebTransportClientBidirectionalStreamStarted,
    WebTransportClientUnidirectionalStreamStarted,
    WebTransportDataEventType,
    WebTransportDataReceived,
    WebTransportStreamReceiveEvents,
    WebTransportStreamSendEvents,
    WebTransportStreamSendingStopped,
    WebTransportStreamTerminationEventType,
    WebTransportUnidirectionalStreamEventType,
)

from riven.exceptions import exceptions

from .error import encode_app_error

if TYPE_CHECKING:
    from ._session_wt import WebTransportSessionProtocol

from enum import IntEnum


class SessionState(IntEnum):
    HANDSHAKE_PENDING = 0
    SESSION_ACCEPTED = 1
    SESSION_REJECTED = 2
    SESSION_CLOSING = 3
    SESSION_CLOSED = 4


class ConnectStreamState(IntEnum):
    CONNECT_STREAM_OPEN = 0
    CONNECT_STREAM_500 = 1
    CONNECT_STREAM_ENDED = 2
    CONNECT_STREAM_RESET = 3


class RCPAppState(IntEnum):
    NOT_RUNNING = 0
    RUNNING = 1
    CLOSED_WITH_ERROR = 2
    CLOSED = 3


class SessionTeardownState(IntEnum):
    NOT_REQUESTED = 0
    STARTED = 1
    FINISHED = 2


def can_stop_sending(stream_id: int) -> bool:
    """Return True if STOP_SENDING can be sent on the stream."""
    return stream_is_client_initiated(stream_id) or not stream_is_unidirectional(stream_id)


def can_reset_stream(stream_id: int) -> bool:
    """Return True if RESET_STREAM can be sent on the stream."""
    return not (stream_is_client_initiated(stream_id) and stream_is_unidirectional(stream_id))


class WebTransportReceiverQueue:
    """An implementation for managing rcp webtransport stream receive events asynchronously"""

    def __init__(self, stream: WebTransportStream):
        self.stream = stream
        self.waiters: deque[asyncio.Future[None]] = deque()
        self.sending_stopped_event: WebTransportStreamSendingStopped | None = None
        self.receiving_ended_delivered = False

    async def get_event(self) -> WebTransportStreamReceiveEvents:
        """Wait for and return the next receive event."""
        while True:
            if self.sending_stopped_event is not None:
                event = self.sending_stopped_event
                self.sending_stopped_event = None
                return event

            if self.stream.can_read and (
                not self.stream._buffer_is_empty()
                or (self.stream.receiving_stopped and not self.receiving_ended_delivered)
            ):
                self.receiving_ended_delivered = self.stream.receiving_stopped
                event: WebTransportDataReceived = {
                    "type": WebTransportDataEventType.RECEIVED,
                    "data": self.stream._consume_buffer(),
                    "receiving_ended": self.stream.receiving_stopped,
                }
                return event

            # A cleanly ended receive direction may still have buffered data.
            # Report disconnection only after that data has been drained.
            if self.stream.stream_disconnected:
                return {
                    "type": WebTransportStreamTerminationEventType.DISCONNECT,
                    "error_code": self.stream.error_code,
                }

            waiter = asyncio.get_running_loop().create_future()
            self.waiters.append(waiter)
            try:
                await waiter
            finally:
                # Cancellation and wake-all can leave already completed waiters
                # in the deque; remove this one without disturbing other readers.
                try:
                    self.waiters.remove(waiter)
                except ValueError:
                    pass

    def wake_waiter(self) -> None:
        while self.waiters:
            waiter = self.waiters.popleft()
            if not waiter.done():
                waiter.set_result(None)
                break

    def wake_all_waiters(self) -> None:
        while self.waiters:
            waiter = self.waiters.popleft()
            if not waiter.done():
                waiter.set_result(None)

    def set_sending_stopped(self) -> None:
        self.sending_stopped_event = {
            "type": WebTransportStreamTerminationEventType.SENDING_STOPPED,
            "error_code": self.stream.error_code,
        }
        self.wake_all_waiters()


class WebTransportStream:
    _IS_UNIDIRECTIONAL = 1 << 0
    _IS_CLIENT_INITIATED = 1 << 1
    _RECEIVING_STOPPED = 1 << 2
    _SENDING_STOPPED = 1 << 3
    _STREAM_DISCONNECTED = 1 << 4

    def __init__(self, stream_id: int, session_id: int, protocol: WebTransportSessionProtocol):
        self.stream_id = stream_id
        self.session_id = session_id
        self.protocol = protocol
        self._flags: int = 0
        self._error_code: int = 0
        self.stream_data_buffer: bytearray | None = None
        self._queue = WebTransportReceiverQueue(stream=self)
        self._init_stream()

    def _init_stream(self) -> None:
        self.is_client_initiated = stream_is_client_initiated(self.stream_id)
        self.is_unidirectional = stream_is_unidirectional(self.stream_id)
        self.receiving_stopped = not self.can_read
        self.sending_stopped = not self.can_write

        # non readable stream's reading is ended at start
        if self.can_read:
            self.stream_data_buffer = bytearray()

        if self.is_client_initiated:
            if self.is_unidirectional:
                event: WebTransportClientUnidirectionalStreamStarted = {
                    "type": WebTransportUnidirectionalStreamEventType.CLIENT,
                    "receiver": self.receive,
                    "sender": self.send,
                }
            else:
                event: WebTransportClientBidirectionalStreamStarted = {
                    "type": WebTransportBidirectionalStreamEventType.CLIENT,
                    "receiver": self.receive,
                    "sender": self.send,
                }
            self.protocol._queue.put_nowait(event)

    def _get_flag(self, mask: int) -> bool:
        return bool(self._flags & mask)

    def _set_flag(self, mask: int, value: bool) -> None:
        if value:
            self._flags |= mask
        else:
            self._flags &= ~mask

    def _feed_data(self, data: bytes) -> None:
        """Feed incoming data into the stream's read buffer."""
        if not data or self.stream_data_buffer is None:
            return

        self.stream_data_buffer.extend(data)
        self._queue.wake_waiter()

    def _consume_buffer(self) -> bytes:
        """Consume all currently buffered stream data."""
        if self.stream_data_buffer is not None and not self.stream_data_buffer:
            return b""
        data = bytes(self.stream_data_buffer)
        self.stream_data_buffer.clear()
        return data

    def _buffer_is_empty(self) -> bool:
        return not self.stream_data_buffer

    @property
    def error_code(self) -> int:
        "Error code sent by peer or 0 if not available"
        return self._error_code

    @property
    def closed(self) -> bool:
        """Return True when both the reading and writing directions are fully closed
        (network-side and application-side).

        .. note::
            For unidirectional streams, the unavailable direction is considered
            closed by default, depending on the stream's initiator.
        """
        return self.sending_stopped and self.receiving_stopped

    @property
    def can_read(self) -> bool:
        if not self.is_unidirectional:
            return True

        elif self.is_client_initiated:
            return True

        return False

    @property
    def can_write(self) -> bool:
        if self.is_unidirectional and self.can_read:
            return False

        return True

    @property
    def is_unidirectional(self) -> bool:
        return self._get_flag(self._IS_UNIDIRECTIONAL)

    @is_unidirectional.setter
    def is_unidirectional(self, value: bool) -> None:
        self._set_flag(self._IS_UNIDIRECTIONAL, value)

    @property
    def is_client_initiated(self) -> bool:
        return self._get_flag(self._IS_CLIENT_INITIATED)

    @is_client_initiated.setter
    def is_client_initiated(self, value: bool) -> None:
        self._set_flag(self._IS_CLIENT_INITIATED, value)

    @property
    def receiving_stopped(self) -> bool:
        "set to true once receiving side of stream is closed"
        return self._get_flag(self._RECEIVING_STOPPED)

    @receiving_stopped.setter
    def receiving_stopped(self, value: bool) -> None:
        self._set_flag(self._RECEIVING_STOPPED, value)
        if value and self.sending_stopped:
            self.stream_disconnected = True
        if value:
            self._queue.wake_all_waiters()

    @property
    def sending_stopped(self) -> bool:
        "set to true once sending side of stream is closed"
        return self._get_flag(self._SENDING_STOPPED)

    @sending_stopped.setter
    def sending_stopped(self, value: bool) -> None:
        self._set_flag(self._SENDING_STOPPED, value)
        if value and self.receiving_stopped:
            self.stream_disconnected = True

    @property
    def stream_disconnected(self) -> bool:
        "set to true once both side of streams are closed"
        return self._get_flag(self._STREAM_DISCONNECTED)

    @stream_disconnected.setter
    def stream_disconnected(self, value: bool) -> None:
        self._set_flag(self._STREAM_DISCONNECTED, value)
        if value:
            self._queue.wake_all_waiters()

    async def receive(self) -> WebTransportStreamReceiveEvents:
        return await self._queue.get_event()

    async def send(self, event: WebTransportStreamSendEvents) -> None:
        event_type = event["type"]

        if event_type == WebTransportDataEventType.SEND:
            if not self.can_write or self.sending_stopped or self.stream_disconnected:
                raise exceptions.ClientDisconnected("WebTransport stream send side is closed")

            self.protocol.send_quic_stream_data(
                stream_id=self.stream_id,
                data=event["data"],
                end_stream=event.get("sending_ended", False),
            )
            if event.get("sending_ended", False):
                self.sending_stopped = True
            return

        if event_type == WebTransportStreamTerminationEventType.STOP_RECEIVE:
            if self.can_read and not self.receiving_stopped and not self.stream_disconnected:
                error_code = event.get("error_code", 0)
                self.protocol.stop_stream(
                    stream_id=self.stream_id,
                    error_code=encode_app_error(error_code),
                )
                self.receiving_stopped = True
            return

        if event_type == WebTransportStreamTerminationEventType.CLOSE:
            if not self.stream_disconnected:
                self.protocol.terminate_wt_stream(
                    stream_id=self.stream_id,
                    error_code=event.get("error_code", 0),
                )
                self.sending_stopped = True
                self.receiving_stopped = True
            return

        raise ValueError(f"Unsupported WebTransport stream send event: {event_type!r}")
