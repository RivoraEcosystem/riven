from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

from aioquic.asyncio.protocol import QuicConnectionProtocol
from aioquic.buffer import Buffer
from aioquic.h3.connection import H3_ALPN, ErrorCode, FrameType
from aioquic.h3.events import DatagramReceived, DataReceived, HeadersReceived, WebTransportStreamDataReceived
from aioquic.quic.events import (
    ConnectionTerminated,
    ProtocolNegotiated,
    StopSendingReceived,
    StreamReset,
)
from rcp import (
    H3_FORBIDDEN_HEADERS,
    HTTPScheme,
    HTTPScope,
    HTTPVersions,
    RequestMethod,
    ScopeType,
    WebTransportScope,
)
from rcp.http.events import Headers

from .._config import APPLICATION_INTERFACE_SPEC, RivenConfig
from ..exceptions import exceptions
from ..logger.constants import NETWORK_LOG_LEVEL, NETWORK_LOGGER_NAME
from ._session_wt import WebTransportSessionProtocol, get_webtransport_stream_header_size
from ._stream_h3 import ConnectionInfo, HTTP3Stream
from ._stream_wt import WebTransportStream, can_reset_stream, can_stop_sending
from .error import WebTransportApplicationErrorCode, encode_app_error
from .h3_protocol import H3Protocol

if TYPE_CHECKING:
    from ..server import RivenState

access_logger = logging.getLogger("riven.access")
protocol_logger = logging.getLogger("riven.protocol")
network_logger = logging.getLogger(NETWORK_LOGGER_NAME)

type Stream = HTTP3Stream | WebTransportStream


def send_goaway_and_disconnect(
    protocol: RivenH3, error_code: int = ErrorCode.H3_NO_ERROR, reason_phrase="Server Shutting down"
):
    """
    Encodes the GOAWAY frame using aioquic's Buffer and immediately queues
    a CONNECTION_CLOSE so they are packed into the same UDP envelope.
    """
    quic_conn = protocol._quic

    # USE H3_CONNECTION's internal local control stream id variable
    control_stream_id = protocol._http._local_control_stream_id

    # Encode HTTP/3 GOAWAY frame using aioquic's buffer class
    buf = Buffer(capacity=32)
    buf.push_uint_var(FrameType.GOAWAY)  # Frame Type (0x07)

    payload_buffer = Buffer(capacity=16)
    payload_buffer.push_uint_var(protocol.highest_seen_stream_id)
    payload_len = payload_buffer.tell()

    buf.push_uint_var(payload_len)
    buf.push_uint_var(protocol.highest_seen_stream_id)

    # Retrieve bytes cleanly by reading the data property
    # from index 0 up to where the pointer stopped (tell)
    goaway_frame_bytes = buf.data[: buf.tell()]

    # Queue GOAWAY frame
    quic_conn.send_stream_data(control_stream_id, data=goaway_frame_bytes)

    # Immediately queue connection level CONNECTION_CLOSE frame
    quic_conn.close(error_code=error_code, reason_phrase=reason_phrase)

    # Flush both frames together instantly into same network envelope
    protocol.transmit()


class RivenH3(QuicConnectionProtocol):
    """
    Riven HTTP/3 Quic protocol wrapper over aioquic QuicConnectionProtocol
    to handle HTTP/3 events and manage streams, connections, and application state.
    It also implements custom logic for handling headers, stream creation, and connection termination.
    """

    def __init__(
        self, config: RivenConfig, app_state: dict[str, Any], server_state: RivenState, *args, **kwargs
    ):
        if not config.loaded:
            config.load()
        super().__init__(*args, **kwargs)
        self.connection_id = self._quic.host_cid
        self.config = config
        self.app_state = app_state
        self.server_state = server_state
        self._active_streams_sessions: dict[int, Stream | WebTransportSessionProtocol] = dict()
        self._http = None
        self._disconnected = False
        self.server_state.add_connection(self)  # add connection to server state

        # highest value of seen streamID
        self.highest_seen_stream_id: int = 0

    def add_stream_session(self, stream: Stream | WebTransportSessionProtocol, stream_id: int) -> None:
        self._active_streams_sessions[stream_id] = stream

    def get_stream_session(self, stream_id: int) -> Stream | WebTransportSessionProtocol:
        return self._active_streams_sessions[stream_id]

    def quic_event_received(self, event):
        if isinstance(event, ProtocolNegotiated):
            if event.alpn_protocol == H3_ALPN[0]:  # confirm HTTP3
                self._http = H3Protocol(
                    quic=self._quic, enable_webtransport=self.config.enable_webtransport
                )  # Upgrade to HTTP3

        elif isinstance(event, ConnectionTerminated):
            self._schedule_disconnect(event)

        elif isinstance(event, StreamReset) or isinstance(event, StopSendingReceived):
            self._handle_stream_interrupt(event)

        if self._http:
            for http_event in self._http.handle_event(event):
                if isinstance(http_event, HeadersReceived):
                    # event streamID value higher than stored value
                    if http_event.stream_id > self.highest_seen_stream_id:
                        self.highest_seen_stream_id = http_event.stream_id

                    self._create_stream(event=http_event)
                elif isinstance(http_event, DataReceived):
                    stream = self.get_stream_session(http_event.stream_id)

                    if isinstance(stream, HTTP3Stream):
                        if stream._closed:
                            self.reset_stream(
                                stream_id=http_event.stream_id, error_code=ErrorCode.H3_INTERNAL_ERROR
                            )
                            stream._stream_reset = True
                            network_logger.log(
                                NETWORK_LOG_LEVEL,
                                "Failed to handle HTTP/3 DataReceived event for stream %d - "
                                "Stream Closed By Application (client IP:PORT %s)",
                                http_event.stream_id,
                                self._client_address(),
                            )
                            return

                        if http_event.stream_ended:
                            stream.more_body = False
                            stream._request_complete = True

                        stream._body += http_event.data  # add event data to stream's body

                    elif isinstance(stream, WebTransportSessionProtocol):
                        stream.handle_webtransport_event(event=http_event)
                    else:  # Unknown stream type
                        self.reset_stream(
                            stream_id=http_event.stream_id, error_code=ErrorCode.H3_INTERNAL_ERROR
                        )
                        network_logger.log(
                            NETWORK_LOG_LEVEL,
                            "Failed to handle HTTP/3 DataReceived event for stream %d "
                            "- Invalid Stream Type %s (client IP:PORT %s)",
                            http_event.stream_id,
                            type(stream).__name__ if stream is not None else "None",
                            self._client_address(),
                        )
                        self.remove_stream(http_event.stream_id, self)
                elif isinstance(http_event, WebTransportStreamDataReceived):
                    session = self.get_stream_session(http_event.session_id)

                    if isinstance(session, WebTransportSessionProtocol):
                        session.handle_webtransport_event(event=http_event)
                    else:
                        if can_stop_sending(stream_id=http_event.stream_id):
                            self._quic.stop_stream(
                                stream_id=http_event.stream_id,
                                error_code=encode_app_error(
                                    code=WebTransportApplicationErrorCode.WT_APP_INTERNAL_ERROR
                                ),
                            )

                        if can_reset_stream(stream_id=http_event.stream_id):
                            self._quic.reset_stream_at(
                                stream_id=http_event.stream_id,
                                error_code=encode_app_error(
                                    WebTransportApplicationErrorCode.WT_APP_INTERNAL_ERROR
                                ),
                                reliable_size=get_webtransport_stream_header_size(
                                    stream_id=http_event.stream_id, session_id=http_event.session_id
                                ),
                            )

                        self.transmit()

                        network_logger.log(
                            NETWORK_LOG_LEVEL,
                            "Failed to handle WebTransportStreamDataReceived event for session %d "
                            "- Invalid Session Type %s (client IP:PORT %s)",
                            http_event.session_id,
                            type(session).__name__ if session is not None else "None",
                            self._client_address(),
                        )
                        # TODO: session teardown logic after session level error
                elif isinstance(http_event, DatagramReceived):
                    session = self.get_stream_session(http_event.stream_id)
                    if isinstance(session, WebTransportSessionProtocol):
                        session.handle_webtransport_event(event=http_event)
                    else:
                        if can_stop_sending(stream_id=http_event.stream_id):
                            self._quic.stop_stream(
                                stream_id=http_event.stream_id,
                                error_code=encode_app_error(
                                    code=WebTransportApplicationErrorCode.WT_APP_INTERNAL_ERROR
                                ),
                            )

                        if can_reset_stream(stream_id=http_event.stream_id):
                            self._quic.reset_stream_at(
                                stream_id=http_event.stream_id,
                                error_code=encode_app_error(
                                    WebTransportApplicationErrorCode.WT_APP_INTERNAL_ERROR
                                ),
                                reliable_size=get_webtransport_stream_header_size(
                                    stream_id=http_event.stream_id, session_id=http_event.session_id
                                ),
                            )

                        self.transmit()

                        network_logger.log(
                            NETWORK_LOG_LEVEL,
                            "Failed to handle DatagramReceived event for session %d "
                            "- Invalid Session Type %s (client IP:PORT %s)",
                            http_event.stream_id,
                            type(session).__name__ if session is not None else "None",
                            self._client_address(),
                        )
                        # TODO: session teardown logic after session level error

        else:
            super().quic_event_received(event=event)  # pass unhandled event to parent class event handler

    def _create_stream(self, event: HeadersReceived) -> None:
        """
        Parse pseudo headers of H3 Events and create Stream and Call the application for valid requests,
        but reject requests that exceed the configured maximum header size
        """
        try:
            if not isinstance(event, HeadersReceived):
                raise exceptions.InvalidEvent(event)

            header_size = self.header_list_size(event.headers)

            if (
                self.config.max_header_size > 0  # rejecting if headers exceed limit
                and header_size > self.config.max_header_size
            ):
                if not self._disconnected:
                    self.send_http_headers(
                        stream_id=event.stream_id,
                        headers=[
                            (b":status", b"431"),
                            (b"content-length", b"0"),
                        ],
                        end_stream=True,
                    )
                return

            method = None
            scheme = None
            raw_target = None
            headers = []
            authority = None
            normal_header = False
            host = None
            protocol = None

            # Iterate instead of using dict() to preserve duplicate HTTP headers
            # while validating pseudo-headers individually.
            for name, value in event.headers:
                if name != name.lower():
                    raise exceptions.H3MalformedMessage(f"Header name must be lowercase: {name!r}")

                if name.startswith(b":"):
                    if normal_header:
                        # Check RFC 9114 4.1.2 https://datatracker.ietf.org/doc/html/rfc9114#section-4.1.2
                        raise exceptions.H3MalformedMessage(
                            "Request Malformed - Pseudo headers after normal headers"
                        )

                    if name == b":method":
                        if method is not None:
                            raise exceptions.H3MalformedMessage("Duplicate pseudo header :method")
                        try:
                            method = RequestMethod(value)  # accept only Uppercase Methods
                            # reject CONNECT method if WebTransport is not enabled
                            if method == RequestMethod.CONNECT and not self.config.enable_webtransport:
                                raise exceptions.UnsupportedMethod("CONNECT")
                        except ValueError:
                            raise exceptions.MethodNotAllowed(value.decode("ascii", "replace"))

                    elif name == b":scheme":
                        if scheme is not None:
                            raise exceptions.H3MalformedMessage("Duplicate pseudo header :scheme")
                        try:
                            scheme = HTTPScheme(value)
                        except ValueError:
                            raise exceptions.InvalidScheme(value.decode("ascii", "replace"))

                    elif name == b":authority":
                        if authority is not None:
                            raise exceptions.H3MalformedMessage("Duplicate pseudo header :authority")
                        try:
                            authority = value.decode("ascii")
                        except UnicodeDecodeError:
                            raise exceptions.InvalidAuthority(value)

                    elif name == b":path":
                        if raw_target is not None:
                            raise exceptions.H3MalformedMessage("Duplicate pseudo header :path")
                        raw_target = value

                    elif name == b":protocol":
                        if protocol is not None:
                            raise exceptions.H3MalformedMessage("Duplicate pseudo header :protocol")
                        protocol = value

                    else:
                        raise exceptions.InvalidPseudoHeader(name.decode("ascii", "replace"))

                else:
                    if name == b"te" and not value.lower() == b"trailers":
                        raise exceptions.H3MalformedMessage("Invalid value for header: 'te'")

                    if name in H3_FORBIDDEN_HEADERS:
                        raise exceptions.H3MalformedMessage(f"Forbidden headers in request: {name!r}")

                    if name == b"host":  # store host header
                        host = value

                    headers.append((name, value))
                    normal_header = True  # normal headers started can't accept pseudo headers now

            if method is None:
                raise exceptions.MethodNotAllowed()

            if scheme in (HTTPScheme.HTTP, HTTPScheme.HTTPS):
                if authority is None or authority == "":
                    raise exceptions.InvalidAuthority()

            if raw_target is None:
                raise exceptions.InvalidPath()
            # reject authority and host header if both exists but their value dont match check :-
            # https://datatracker.ietf.org/doc/html/rfc9114#section-4.3.1-4
            if authority is not None and host is not None:
                if authority.encode("ascii") != host:
                    raise exceptions.H3MalformedMessage(":authority and Host do not match")

            # Validate :protocol pseudo header for WebTransport
            if protocol is not None and protocol != b"webtransport":
                raise exceptions.H3MalformedMessage(
                    "Invalid value for pseudo header :protocol - must be 'webtransport'"
                )

            if self.config.application_interface == "asgi" and not host:
                # add host header if application_interface is set to ASGI
                headers.append((b"host", authority.encode("ascii")))

            # Target validation
            is_asterisk_form = raw_target == b"*"

            if is_asterisk_form:
                if method != RequestMethod.OPTIONS:
                    raise exceptions.InvalidPath(raw_target)
            elif not (
                raw_target.startswith(b"/")
                or raw_target.startswith(b"http://")
                or raw_target.startswith(b"https://")
            ):
                raise exceptions.InvalidPath(raw_target)

            # Split path and query string
            raw_path, _, query_string = raw_target.partition(b"?")

            try:
                # convert to empty string if its a astrik
                path = "" if is_asterisk_form else raw_path.decode("utf-8")
            except UnicodeDecodeError:
                raise exceptions.InvalidPath(raw_path)

            client = self._quic._network_paths[0].addr  # client info from network paths
            server = self._transport.get_extra_info("sockname")  # server info from _transport

            if method == RequestMethod.CONNECT:
                if protocol != b"webtransport":
                    raise exceptions.H3MalformedMessage("CONNECT requires :protocol = webtransport")
                if event.stream_ended:
                    raise exceptions.WebTransportConnectStreamEnded(
                        "WebTransport CONNECT Stream ended before establishing session"
                    )

                scope: WebTransportScope = {
                    "type": ScopeType.WEBTRANSPORT,
                    "http_version": HTTPVersions.HTTP3,
                    "method": method,
                    "scheme": scheme,
                    "authority": authority,
                    "path": path,
                    "raw_path": raw_path,
                    "query_string": query_string,
                    "root_path": self.config.root_path,
                    "headers": headers,
                    "client": client,
                    "server": server,
                    "state": self.app_state.copy(),
                }
                if self.config.application_interface == "asgi":
                    scope["asgi"] = APPLICATION_INTERFACE_SPEC["asgi"]
                else:
                    scope["rcp"] = APPLICATION_INTERFACE_SPEC["rcp"]

                session = WebTransportSessionProtocol(protocol=self, scope=scope)

                # complete webtransport session handshake before adding it to active streams mapping
                session.handle_session_start()
                # add session to active sessions
                self.add_stream_session(stream=session, stream_id=event.stream_id)
                return

            else:
                http_scope: HTTPScope = {
                    "type": ScopeType.HTTP,
                    "http_version": HTTPVersions.HTTP3,
                    "method": method,
                    "scheme": scheme,
                    "authority": authority,
                    "path": path,
                    "raw_path": raw_path,
                    "query_string": query_string,
                    "root_path": self.config.root_path,
                    "headers": headers,
                    "client": client,
                    "server": server,
                    "state": self.app_state.copy(),
                }

                if self.config.application_interface == "asgi":
                    http_scope["asgi"] = APPLICATION_INTERFACE_SPEC["asgi"]
                else:
                    http_scope["rcp"] = APPLICATION_INTERFACE_SPEC["rcp"]

                connection = ConnectionInfo(
                    stream_id=event.stream_id,
                    server=server,
                    client=client,
                )

                stream = HTTP3Stream(  # build http stream
                    connection=connection,
                    stream_id=event.stream_id,
                    scope=http_scope,
                    protocol=self,
                )

                if self._disconnected:
                    return

                self.add_stream_session(stream=stream, stream_id=event.stream_id)
                app = self.config.loaded_application
                application_task = asyncio.get_event_loop().create_task(
                    stream.run_rcp(app=app)
                )  # create task
                self.server_state.application_tasks.add(application_task)  # store task in server state
                # remove task on done
                application_task.add_done_callback(self.server_state.application_tasks.discard)

        except (
            exceptions.InvalidPath,
            exceptions.InvalidAuthority,
            exceptions.InvalidScheme,
            exceptions.MethodNotAllowed,
            exceptions.DuplicatePseudoHeader,
            exceptions.InvalidPseudoHeader,
            exceptions.MalformedRequest,
            exceptions.H3MalformedMessage,
        ) as err:
            # reset stream on request malformed errors
            self.reset_stream(stream_id=event.stream_id, error_code=ErrorCode.H3_MESSAGE_ERROR)
            network_logger.log(
                NETWORK_LOG_LEVEL,
                "Malformed HTTP/3 request received on stream %d from client IP:PORT %s",
                event.stream_id,
                self._client_address(),
                exc_info=err,
            )

        except exceptions.InvalidEvent as err:
            self.reset_stream(stream_id=event.stream_id, error_code=ErrorCode.H3_INTERNAL_ERROR)
            network_logger.log(
                NETWORK_LOG_LEVEL,
                "Malformed HTTP/3 request received on stream %d from client IP:PORT %s",
                event.stream_id,
                self._client_address(),
                exc_info=err,
            )

        except exceptions.UnsupportedMethod as err:
            self.send_http_headers(
                stream_id=event.stream_id,
                headers=[
                    (b":status", b"405"),
                    # Standard requirement for a 405 response to send allowed methods
                    (b"allow", b"GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS, TRACE"),
                    (b"content-length", b"0"),
                ],
                end_stream=True,  # Smooth termination of response
            )
            network_logger.log(
                NETWORK_LOG_LEVEL,
                "WebTransport CONNECT request received on stream %d "
                "please enable WebTransport using --enable-webtransport (client IP:PORT %s)",
                event.stream_id,
                self._client_address(),
                exc_info=err,
            )

    def _schedule_disconnect(self, event: ConnectionTerminated):
        """Handle an HTTP/3 connection termination for all active streams."""
        try:
            if not isinstance(event, ConnectionTerminated):
                raise exceptions.InvalidEvent(event)
            self._disconnected = True

            for stream in self._active_streams_sessions.values():
                try:
                    if not isinstance(stream, HTTP3Stream):
                        continue

                    stream.close()
                except Exception as e:
                    network_logger.log(
                        NETWORK_LOG_LEVEL,
                        "Exception while closing stream %d after connection termination "
                        "for client IP:PORT %s",
                        stream.stream_id,
                        self._client_address(),
                        exc_info=e,
                    )
                    continue

            self.server_state.remove_connection(self)  # remove connection from server state
        except exceptions.InvalidEvent as err:
            network_logger.log(
                NETWORK_LOG_LEVEL,
                "Failed to handle connection termination for client IP:PORT %s",
                self._client_address(),
                exc_info=err,
            )

    def _handle_stream_interrupt(self, event: StopSendingReceived | StreamReset):
        # FIXME: handle stop sending and stream reset logic separately
        try:
            if not isinstance(event, (StreamReset, StopSendingReceived)):
                raise exceptions.InvalidEvent(event)

            stream = self.get_stream_session(event.stream_id)

            if stream is None:
                # Stream already closed/reset or unknown stream
                return

            if isinstance(stream, WebTransportStream):
                stream._error_code = event.error_code
                if isinstance(event, StreamReset):
                    stream.receiving_stopped = True
                else:
                    stream.sending_stopped = True
                    stream._queue.set_sending_stopped()
                return

            if not isinstance(stream, HTTP3Stream):
                raise exceptions.InvalidStream(stream, HTTP3Stream)

            stream.close()
            stream._stream_reset = True

        except (exceptions.InvalidEvent, exceptions.InvalidStream) as err:
            network_logger.log(
                NETWORK_LOG_LEVEL,
                "Failed to handle HTTP/3 stream interrupt for stream %d from client IP:PORT %s",
                event.stream_id,
                self._client_address(),
                exc_info=err,
            )

    def _client_address(self) -> str:
        """Return the peer address for network diagnostic logs."""
        network_paths = self._quic._network_paths
        if not network_paths:
            return "unknown"

        address = network_paths[0].addr
        if isinstance(address, tuple) and len(address) >= 2:
            host, port = str(address[0]), address[1]
            if ":" in host and not host.startswith("["):
                host = f"[{host}]"
            return f"{host}:{port}"

        return str(address)

    @staticmethod
    def header_list_size(headers):
        return sum(len(name) + len(value) + 32 for name, value in headers)

    def is_lowercase_header(name: bytes) -> bool:  # return True only if there is no uppercase character
        return not any(65 <= c <= 90 for c in name)

    def remove_stream(
        self,
        stream_id: int,
        remover: HTTP3Stream | WebTransportSessionProtocol | RivenH3,
    ) -> None:
        """
        Remove a registered stream or WebTransport session after validating
        the ownership and authorization of the requesting object.

        Removal permissions are strictly enforced according to the remover type:

        * RivenH3:
            May remove any registered stream or WebTransport session.

        * HTTP3Stream:
            May only remove itself. The following conditions must both hold:
                - `stream_id == remover.stream_id`
                - The registered object for `stream_id` is `remover`.

            If an HTTP3Stream attempts to remove another object, the requesting
            stream is removed from the active registry (if it is still registered
            under its own stream ID) before raising OperationForbidden.

        * WebTransportSessionProtocol:
            May remove:
                - Itself, provided the registered object is the same session.
                - A WebTransportStream belonging to that exact session.

            A session cannot remove another WebTransport session or a stream
            belonging to another WebTransport session.

        * WebTransportStream:
            Cannot remove itself or any other stream or session.
            Removal of WebTransportStream instances must be performed
            by their owning WebTransportSessionProtocol or RivenH3.

        :param stream_id:
            ID of the registered stream or WebTransport session to remove.

        :param remover:
            Object requesting the removal. Must be an instance of
            HTTP3Stream, WebTransportSessionProtocol, or RivenH3.

        :raises ~riven.exceptions.exceptions.OperationForbidden:
            If the remover is not an allowed type or is not authorized
            to remove the requested stream or session.

            Specifically:
                - HTTP3Stream attempts to remove an object other than itself.
                - WebTransportStream attempts any removal.
                - WebTransportSessionProtocol attempts to remove another
                  session or a stream that does not belong to it.
        """

        if not isinstance(
            remover,
            (HTTP3Stream, WebTransportStream, WebTransportSessionProtocol, RivenH3),
        ):
            protocol_logger.debug(
                "Forbidden operation - Invalid remover type %s attempted to remove stream_id %d",
                type(remover).__name__,
                stream_id,
            )
            raise exceptions.OperationForbidden(f"Unexpected remover type: {type(remover).__name__}")

        # RivenH3 has unrestricted removal permissions.
        if isinstance(remover, RivenH3):
            self._active_streams_sessions.pop(stream_id, None)
            return

        # WebTransportStream instances cannot remove anything
        if isinstance(remover, WebTransportStream):
            protocol_logger.debug(
                "Forbidden operation - WebTransportStream with stream_id %d attempted to remove stream_id %d",
                remover.stream_id,
                stream_id,
            )
            raise exceptions.OperationForbidden(
                "WebTransportStream cannot remove itself or other streams/sessions"
            )

        target = self._active_streams_sessions.get(stream_id)

        # WebTransportSessionProtocol can only remove itself or its own streams
        if isinstance(remover, WebTransportSessionProtocol):
            # A session can remove itself
            if target is remover:
                self._active_streams_sessions.pop(stream_id, None)
                return

            # A session can remove only WebTransportStream instances
            # belonging to that exact session
            if isinstance(target, WebTransportStream):
                if target.protocol is remover:
                    self._active_streams_sessions.pop(stream_id, None)
                    return

            protocol_logger.debug(
                "Forbidden operation - WebTransportSessionProtocol with "
                "session_id %d attempted to remove unauthorized stream_id %d",
                remover.session_id,
                stream_id,
            )
            raise exceptions.OperationForbidden(
                "WebTransportSessionProtocol can only remove itself "
                "or WebTransportStream instances belonging to its session"
            )

        # HTTP3Stream can only remove itself.
        if isinstance(remover, HTTP3Stream):
            if target is remover and remover.stream_id == stream_id:
                self._active_streams_sessions.pop(stream_id, None)
                return

            protocol_logger.debug(
                "Forbidden operation - HTTP3Stream with stream_id %d attempted to remove stream_id %d",
                remover.stream_id,
                stream_id,
            )

            # Remove the unauthorized remover itself, if still registered.
            if self._active_streams_sessions.get(remover.stream_id) is remover:
                self._active_streams_sessions.pop(remover.stream_id, None)

            raise exceptions.OperationForbidden(
                "HTTP3Stream cannot remove streams or sessions other than itself"
            )

    def send_quic_stream_data(
        self,
        stream_id: int,
        data: bytes,
        end_stream: bool = False,
    ) -> None:
        """Write data to a QUIC stream and flush immediately."""
        self._quic.send_stream_data(
            stream_id=stream_id,
            data=data,
            end_stream=end_stream,
        )
        self.transmit()

    def send_http_headers(
        self,
        stream_id: int,
        headers: Headers,
        end_stream: bool = False,
    ) -> None:
        """Write HTTP headers to a stream and flush immediately."""
        self._http.send_headers(
            stream_id=stream_id,
            headers=headers,
            end_stream=end_stream,
        )
        self.transmit()

    def send_http_data(
        self,
        stream_id: int,
        data: bytes,
        end_stream: bool = False,
    ) -> None:
        """Write HTTP data to a stream and flush immediately."""
        self._http.send_data(
            stream_id=stream_id,
            data=data,
            end_stream=end_stream,
        )
        self.transmit()

    def stop_stream(
        self,
        stream_id: int,
        error_code: int,
    ) -> None:
        """Write `STOP_SENDING` frame on a stream and flush immediately."""
        self._quic.stop_stream(
            stream_id=stream_id,
            error_code=error_code,
        )
        self.transmit()

    def reset_stream(
        self,
        stream_id: int,
        error_code: int,
    ) -> None:
        """Write `RESET_STREAM` frame on a stream and flush immediately."""
        self._quic.reset_stream(
            stream_id=stream_id,
            error_code=error_code,
        )
        self.transmit()

    def send_datagram(self, stream_id: int, data: bytes) -> None:
        """Write HTTP DATAGRAM and flush immediately."""
        self._http.send_datagram(stream_id=stream_id, data=data)
        self.transmit()
