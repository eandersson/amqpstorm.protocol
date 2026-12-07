import struct
from collections.abc import Callable
from typing import Any

from amqpstorm_protocol import encoding
from amqpstorm_protocol import exception
from amqpstorm_protocol import spec

PACK_FRAME_HEADER = struct.Struct(">BHI")
_PACK_FRAME_HEADER = PACK_FRAME_HEADER.pack
_UNPACK_FRAME_HEADER = PACK_FRAME_HEADER.unpack_from
_UNPACK_LONG = encoding.PACK_LONG.unpack_from
_UNPACK_CONTENT_HEADER = struct.Struct(">HHQ").unpack_from

_FRAME_HEADER_SIZE = 7
FRAME_OVERHEAD = _FRAME_HEADER_SIZE + 1

# frame header + class + weight + body size, then the properties the caller appends.
_PACK_CONTENT_HEADER_PREFIX = struct.Struct(">BHIHHQ").pack
# The same, plus empty property flags and the frame end: a complete 22-byte frame.
_PACK_EMPTY_CONTENT_HEADER = struct.Struct(">BHIHHQHB").pack
_EMPTY_HEADER_PAYLOAD = 14
_PACK_LONG_INTO = encoding.PACK_LONG.pack_into

PROTOCOL_HEADER = b"AMQP\x00\x00\x09\x01"
_PROTOCOL_NAME = PROTOCOL_HEADER[:4]
_PROTOCOL_NAME_SIZE = len(_PROTOCOL_NAME)
_PROTOCOL_NAME_FIRST_OCTET = _PROTOCOL_NAME[0]
_BASIC_CLASS_ID = 60
_CONTENT_HEADER_SIZE = 12

_FRAME_END = spec.FRAME_END
_FRAME_METHOD = spec.FRAME_METHOD
_FRAME_HEADER = spec.FRAME_HEADER
_FRAME_BODY = spec.FRAME_BODY
_FRAME_HEARTBEAT = spec.FRAME_HEARTBEAT
_METHOD_DECODERS = spec.METHOD_DECODERS
_DECODE_PROPERTIES = spec.Basic.Properties.decode


class ContentHeader:
    """Decoded content-header frame: body size + Basic properties."""

    __slots__ = ("body_size", "properties")

    def __init__(self, body_size: int, properties: spec.Basic.Properties) -> None:
        self.body_size = body_size
        self.properties = properties


class Heartbeat:
    """Marker type for a received heartbeat frame."""

    __slots__ = ()


HEARTBEAT = Heartbeat()
HEARTBEAT_FRAME = PACK_FRAME_HEADER.pack(_FRAME_HEARTBEAT, 0, 0) + bytes((_FRAME_END,))

type FrameValue = spec.Method | ContentHeader | bytes | Heartbeat
type DispatchCallable = Callable[[int, FrameValue], None]
type _FrameBuffer = bytes | bytearray | memoryview[int]


def append_frame(
    out: bytearray, frame_type: int, channel_id: int, payload: bytes | bytearray | memoryview[int]
) -> None:
    if isinstance(payload, memoryview):
        try:
            payload_size = payload.nbytes
            if not payload.c_contiguous:
                payload = payload.tobytes()
        except ValueError as error:
            raise exception.EncodeError("unavailable frame payload buffer") from error
    else:
        payload_size = len(payload)
        if payload is out:
            payload = bytes(payload)
    try:
        header = _PACK_FRAME_HEADER(frame_type, channel_id, payload_size)
    except struct.error as error:
        raise exception.EncodeError("frame header field outside its wire range") from error
    out += header
    out += payload
    out.append(_FRAME_END)


def append_method_frame(out: bytearray, channel_id: int, method: spec.Method) -> None:
    payload: bytes | bytearray = method.encode()
    if payload is out:
        payload = bytes(payload)
    try:
        header = _PACK_FRAME_HEADER(_FRAME_METHOD, channel_id, len(payload))
    except struct.error as error:
        raise exception.EncodeError("frame header field outside its wire range") from error
    out += header
    out += payload
    out.append(_FRAME_END)


def append_content_header_frame(
    out: bytearray, channel_id: int, body_size: int, properties: spec.Basic.Properties
) -> None:
    """Append a content-header frame, writing its length once the payload is known."""
    start = len(out)
    try:
        out += _PACK_CONTENT_HEADER_PREFIX(
            _FRAME_HEADER, channel_id, 0, _BASIC_CLASS_ID, 0, body_size
        )
        properties.encode(out)
        _PACK_LONG_INTO(out, start + 3, len(out) - start - _FRAME_HEADER_SIZE)
        out.append(_FRAME_END)
    except BaseException as error:
        if len(out) > start:
            del out[start:]
        if isinstance(error, struct.error):
            raise exception.EncodeError("content header field outside its wire range") from error
        raise


def append_empty_content_header_frame(out: bytearray, channel_id: int, body_size: int) -> None:
    """The whole frame for property-less content, in one pack.

    Fixed at 22 bytes, so it cannot exceed a negotiated frame_max, which the handshake
    floors at spec.FRAME_MIN_SIZE.
    """
    try:
        header = _PACK_EMPTY_CONTENT_HEADER(
            _FRAME_HEADER,
            channel_id,
            _EMPTY_HEADER_PAYLOAD,
            _BASIC_CLASS_ID,
            0,
            body_size,
            0,
            _FRAME_END,
        )
    except struct.error as error:
        raise exception.EncodeError("content header field outside its wire range") from error
    out += header


def _decode_method(payload: bytes) -> spec.Method:
    (index,) = _UNPACK_LONG(payload, 0)
    decoder = _METHOD_DECODERS.get(index)
    if decoder is None:
        raise exception.FrameError(
            f"unknown method (class {index >> 16}, method {index & 0xFFFF})"
        )
    return decoder(payload)


def _decode_content_header(payload: bytes) -> ContentHeader:
    class_id, weight, body_size = _UNPACK_CONTENT_HEADER(payload, 0)
    if class_id != _BASIC_CLASS_ID:
        raise exception.FrameError(f"content header for unexpected class {class_id}")
    if weight != 0:
        raise exception.FrameError(f"content header weight must be zero, got {weight}")
    properties, end = _DECODE_PROPERTIES(payload, _CONTENT_HEADER_SIZE)
    if end != len(payload):
        raise exception.FrameError("content properties do not match the frame payload length")
    return ContentHeader(body_size, properties)


class FrameParser:
    """Parse streaming frames with a total size limit. Zero leaves the size unrestricted."""

    __slots__ = ("_buffer", "_dispatch", "_pending", "max_frame_size")

    def __init__(self, dispatch: DispatchCallable, max_frame_size: int) -> None:
        self._buffer = bytearray()
        self._dispatch = dispatch
        # Total size of the buffered frame once its header is validated, else 0.
        self._pending = 0
        self.max_frame_size = max_frame_size

    def feed(self, data: bytes | bytearray | memoryview[Any]) -> None:
        """Consume a chunk of wire bytes. Memoryviews must be C-contiguous."""
        if not isinstance(data, memoryview):
            self._feed(data)
        elif data.nbytes:
            with data.cast("B") as octets:
                self._feed(octets)
        else:
            self._feed(b"")

    def _feed(self, data: _FrameBuffer) -> None:
        buffer = self._buffer
        if not buffer:
            self._parse(data, 0)
            return
        # Give the buffered frame only the bytes it lacks, then parse the rest of data in
        # place rather than copying it through the buffer.
        start = 0
        while buffer:
            pending = self._pending
            if pending:
                # Wait for the rest without parsing the validated header again.
                stop = start + pending - len(buffer)
                if stop > len(data):
                    buffer += data[start:]
                    return
                buffer += data[start:stop]
                start = stop
            else:
                start = self._top_up(data, start)
            try:
                self._parse(buffer, 0)
            except BaseException:
                buffer += data[start:]
                raise
            if start == len(data):
                return
        self._parse(data, start)

    def _top_up(self, data: _FrameBuffer, start: int) -> int:
        """Move bytes from data into the buffer until it starts with a whole frame.

        Returns the offset in data where the moved bytes end.
        """
        buffer = self._buffer
        if len(buffer) < _FRAME_HEADER_SIZE:
            stop = start + _FRAME_HEADER_SIZE - len(buffer)
            buffer += data[start:stop]
            start = min(stop, len(data))
            if len(buffer) < _FRAME_HEADER_SIZE:
                return start
        missing = _UNPACK_LONG(buffer, 3)[0] + FRAME_OVERHEAD - len(buffer)
        if missing > 0:
            stop = start + missing
            buffer += data[start:stop]
            start = min(stop, len(data))
        return start

    def _parse(self, source: _FrameBuffer, offset: int) -> None:
        """Dispatch every complete frame from offset on and keep the rest buffered.

        Source is either the buffer itself, or data while the buffer is empty.
        """
        self._pending = 0
        size = len(source)
        if (
            size - offset >= _FRAME_HEADER_SIZE
            and source[offset] == _PROTOCOL_NAME_FIRST_OCTET
            and source[offset : offset + _PROTOCOL_NAME_SIZE] == _PROTOCOL_NAME
        ):
            # The broker's protocol preamble is one byte longer than a frame header.
            if size - offset < len(PROTOCOL_HEADER):
                self._keep_unparsed_tail(source, offset)
                return
            raise exception.ProtocolVersionError(
                (source[offset + 5], source[offset + 6], source[offset + 7])
            )
        dispatch = self._dispatch
        try:
            while size - offset >= _FRAME_HEADER_SIZE:
                frame_type, channel_id, payload_size = _UNPACK_FRAME_HEADER(source, offset)
                # Read per frame: a callback may renegotiate the limit.
                max_frame_size = self.max_frame_size
                if max_frame_size and payload_size + FRAME_OVERHEAD > max_frame_size:
                    raise exception.FrameError(
                        f"frame of {payload_size + FRAME_OVERHEAD} bytes exceeds "
                        f"negotiated maximum {max_frame_size}"
                    )
                if frame_type == _FRAME_METHOD:
                    pass
                elif frame_type == _FRAME_HEADER or frame_type == _FRAME_BODY:
                    if channel_id == 0:
                        raise exception.FrameError("content frames require a nonzero channel")
                elif frame_type == _FRAME_HEARTBEAT:
                    if channel_id != 0 or payload_size != 0:
                        raise exception.FrameError(
                            "heartbeat requires channel zero and an empty payload"
                        )
                else:
                    raise exception.FrameError(f"unknown frame type {frame_type}")
                payload_start = offset + _FRAME_HEADER_SIZE
                frame_end = payload_start + payload_size
                if frame_end >= size:
                    self._pending = frame_end + 1 - offset
                    break
                if source[frame_end] != _FRAME_END:
                    raise exception.FrameError(
                        f"missing frame-end marker (got 0x{source[frame_end]:02X})"
                    )
                value: FrameValue
                if frame_type == _FRAME_HEARTBEAT:
                    value = HEARTBEAT
                else:
                    if isinstance(source, bytes):
                        payload = source[payload_start:frame_end]
                    else:
                        payload = bytes(memoryview(source)[payload_start:frame_end])
                    if frame_type == _FRAME_BODY:
                        value = payload
                    else:
                        try:
                            if frame_type == _FRAME_METHOD:
                                value = _decode_method(payload)
                            else:
                                value = _decode_content_header(payload)
                        except (struct.error, IndexError) as error:
                            raise exception.FrameError(
                                f"truncated payload for frame type {frame_type}"
                            ) from error
                dispatch(channel_id, value)
                offset = frame_end + 1
        finally:
            self._keep_unparsed_tail(source, offset)

    def _keep_unparsed_tail(self, source: _FrameBuffer, offset: int) -> None:
        buffer = self._buffer
        if source is buffer:
            del buffer[:offset]
        elif offset < len(source):
            buffer += source[offset:]
