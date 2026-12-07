import datetime
import struct
from collections.abc import Callable
from decimal import Decimal
from typing import Any

lazy import logging

from amqpstorm_protocol import exception

PACK_OCTET = struct.Struct(">B")
PACK_SHORT = struct.Struct(">H")
PACK_SHORT_SIGNED = struct.Struct(">h")
PACK_LONG = struct.Struct(">I")
PACK_LONG_SIGNED = struct.Struct(">i")
PACK_LONG_LONG = struct.Struct(">Q")
PACK_LONG_LONG_SIGNED = struct.Struct(">q")
PACK_FLOAT = struct.Struct(">f")
PACK_DOUBLE = struct.Struct(">d")
PACK_SIGNED_BYTE = struct.Struct(">b")
PACK_DECIMAL = struct.Struct(">Bi")

_PACK_LONG = PACK_LONG.pack
_PACK_LONG_LONG = PACK_LONG_LONG.pack
_PACK_LONG_INTO = PACK_LONG.pack_into
_UNPACK_SHORT_SIGNED = PACK_SHORT_SIGNED.unpack_from
_UNPACK_SHORT = PACK_SHORT.unpack_from
_UNPACK_LONG_SIGNED = PACK_LONG_SIGNED.unpack_from
_UNPACK_LONG = PACK_LONG.unpack_from
_UNPACK_LONG_LONG_SIGNED = PACK_LONG_LONG_SIGNED.unpack_from
_UNPACK_LONG_LONG = PACK_LONG_LONG.unpack_from
_UNPACK_FLOAT = PACK_FLOAT.unpack_from
_UNPACK_DOUBLE = PACK_DOUBLE.unpack_from
_UNPACK_DECIMAL = PACK_DECIMAL.unpack_from

# A field-table value's tag and its fixed-size payload, packed in one call.
_PACK_TAGGED_INT8 = struct.Struct(">cb").pack
_PACK_TAGGED_INT16 = struct.Struct(">ch").pack
_PACK_TAGGED_UINT16 = struct.Struct(">cH").pack
_PACK_TAGGED_INT32 = struct.Struct(">ci").pack
_PACK_TAGGED_UINT32 = struct.Struct(">cI").pack
_PACK_TAGGED_INT64 = struct.Struct(">cq").pack
_PACK_TAGGED_FLOAT = struct.Struct(">cf").pack
_PACK_TAGGED_DOUBLE = struct.Struct(">cd").pack
_PACK_TAGGED_DECIMAL = struct.Struct(">cBi").pack

_SHORTSTR_MAX_LEN = 255

MAX_TABLE_DEPTH = 100

_INT8_MIN, _INT8_MAX = -(2**7), 2**7 - 1
_INT16_MIN, _INT16_MAX = -(2**15), 2**15 - 1
_INT32_MIN, _INT32_MAX = -(2**31), 2**31 - 1
_INT64_MIN, _INT64_MAX = -(2**63), 2**63 - 1

_TIMEDELTA = datetime.timedelta
_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
_MAX_POSIX = (datetime.datetime.max.replace(tzinfo=datetime.UTC) - _EPOCH) // datetime.timedelta(
    seconds=1
)

_TOO_DEEP = f"field table nested deeper than {MAX_TABLE_DEPTH} levels"

# Any, not object: memoryview's item type is invariant.
type _DecodeBuffer = bytes | bytearray | memoryview[Any]
type _Payload = bytes | bytearray | memoryview[int]
type _Table = dict[str, Any] | frozendict[str, Any]
type _ValueEncoder = Callable[[bytearray, Any, int], None]
# (payload, offset past the tag, end of the enclosing container, depth) -> (value, offset)
type _ValueDecoder = Callable[[_Payload, int, int, int], tuple[Any, int]]


class UInt16(int):
    """Encode an integer as an unsigned 16-bit field-table value."""

    __slots__ = ()


class UInt32(int):
    """Encode an integer as an unsigned 32-bit field-table value."""

    __slots__ = ()


class Float32(float):
    """Encode a float as a single-precision field-table value."""

    __slots__ = ()


def _shortstr_too_long(value: str) -> exception.EncodeError:
    return exception.EncodeError(
        f"short string exceeds {_SHORTSTR_MAX_LEN} bytes: {value[:50]!r}..."
    )


def encode_shortstr(out: bytearray, value: str) -> None:
    """Append a short string: one length octet + at most 255 bytes of UTF-8.

    Encoded with surrogateescape so any octet sequence received off the wire
    round-trips back out unchanged; user input is validated before it gets here.
    """
    encoded = value.encode("utf-8", "surrogateescape")
    size = len(encoded)
    if size > _SHORTSTR_MAX_LEN:
        raise _shortstr_too_long(value)
    out.append(size)
    out += encoded


def encode_longstr(out: bytearray, value: bytes) -> None:
    """Append a long string: 32-bit length + raw bytes."""
    out += _PACK_LONG(len(value))
    out += value


def _encode_table_int(out: bytearray, value: int, depth: int) -> None:
    if _INT8_MIN <= value <= _INT8_MAX:
        out += _PACK_TAGGED_INT8(b"b", value)
    elif _INT16_MIN <= value <= _INT16_MAX:
        out += _PACK_TAGGED_INT16(b"s", value)
    elif _INT32_MIN <= value <= _INT32_MAX:
        out += _PACK_TAGGED_INT32(b"I", value)
    elif _INT64_MIN <= value <= _INT64_MAX:
        out += _PACK_TAGGED_INT64(b"l", value)
    else:
        raise exception.EncodeError(f"integer out of 64-bit range: {value}")


def _encode_table_bool(out: bytearray, value: bool, depth: int) -> None:
    out += b"t\x01" if value else b"t\x00"


def _encode_table_uint16(out: bytearray, value: UInt16, depth: int) -> None:
    if not 0 <= value <= 2**16 - 1:
        raise exception.EncodeError(f"integer out of unsigned 16-bit range: {value}")
    out += _PACK_TAGGED_UINT16(b"u", value)


def _encode_table_uint32(out: bytearray, value: UInt32, depth: int) -> None:
    if not 0 <= value <= 2**32 - 1:
        raise exception.EncodeError(f"integer out of unsigned 32-bit range: {value}")
    out += _PACK_TAGGED_UINT32(b"i", value)


def _encode_table_float32(out: bytearray, value: Float32, depth: int) -> None:
    try:
        packed = _PACK_TAGGED_FLOAT(b"f", value)
    except (OverflowError, struct.error) as error:
        raise exception.EncodeError(f"float out of single-precision range: {value}") from error
    out += packed


def _encode_table_float(out: bytearray, value: float, depth: int) -> None:
    out += _PACK_TAGGED_DOUBLE(b"d", value)


def _encode_table_str(out: bytearray, value: str, depth: int) -> None:
    encoded = value.encode("utf-8", "surrogateescape")
    out += _PACK_TAGGED_UINT32(b"S", len(encoded))
    out += encoded


def _encode_table_bytes(out: bytearray, value: bytes, depth: int) -> None:
    out += _PACK_TAGGED_UINT32(b"x", len(value))
    out += value


def _encode_table_decimal(out: bytearray, value: Decimal, depth: int) -> None:
    sign, digits, exponent = value.as_tuple()
    if not isinstance(exponent, int):
        raise exception.EncodeError(f"decimal not representable in AMQP: {value}")
    scale = max(-exponent, 0)
    trailing_zeros = max(exponent, 0)
    # A signed 32-bit coefficient has at most ten decimal digits.
    if scale > 255 or (digits != (0,) and len(digits) + trailing_zeros > 10):
        raise exception.EncodeError(f"decimal not representable in AMQP: {value}")
    unscaled = 0
    for digit in digits:
        unscaled = unscaled * 10 + digit
    if unscaled:
        unscaled *= 10**trailing_zeros
    if sign:
        unscaled = -unscaled
    if not _INT32_MIN <= unscaled <= _INT32_MAX:
        raise exception.EncodeError(f"decimal not representable in AMQP: {value}")
    out += _PACK_TAGGED_DECIMAL(b"D", scale, unscaled)


def encode_timestamp(out: bytearray, value: datetime.datetime) -> None:
    """Append a 64-bit POSIX timestamp, interpreting naive datetimes as UTC."""
    if value.utcoffset() is None:
        value = value.replace(tzinfo=datetime.UTC)
    delta = value - _EPOCH
    if delta.days < 0:
        raise exception.EncodeError(f"pre-epoch datetime not representable: {value}")
    posix = delta.days * 86_400 + delta.seconds
    if posix > _MAX_POSIX:
        raise exception.EncodeError(
            f"datetime after 9999-12-31T23:59:59Z cannot be decoded back: {value}"
        )
    out += _PACK_LONG_LONG(posix)


def _encode_table_datetime(out: bytearray, value: datetime.datetime, depth: int) -> None:
    out += b"T"
    encode_timestamp(out, value)


def _encode_table_none(out: bytearray, value: None, depth: int) -> None:
    out += b"V"


def _encode_table_table(out: bytearray, value: _Table, depth: int) -> None:
    if depth >= MAX_TABLE_DEPTH:
        raise exception.EncodeError(_TOO_DEEP)
    out += b"F"
    encode_table(out, value, depth + 1)


def _encode_table_array(out: bytearray, value: list[Any] | tuple[Any, ...], depth: int) -> None:
    if depth >= MAX_TABLE_DEPTH:
        raise exception.EncodeError(_TOO_DEEP)
    out += b"A"
    # Items go to their own buffer: one of them may be out itself.
    items = bytearray()
    depth += 1
    for item in value:
        encoder = _TABLE_ENCODERS_BY_TYPE.get(type(item)) or _find_table_encoder(item)
        encoder(items, item, depth)
    out += _PACK_LONG(len(items))
    out += items


# Exact types are looked up directly; subclasses fall back to the first base listed.
_TABLE_ENCODERS_BY_TYPE: frozendict[type, _ValueEncoder] = frozendict(
    {
        dict: _encode_table_table,
        frozendict: _encode_table_table,
        list: _encode_table_array,
        tuple: _encode_table_array,
        bool: _encode_table_bool,
        UInt16: _encode_table_uint16,
        UInt32: _encode_table_uint32,
        Float32: _encode_table_float32,
        int: _encode_table_int,
        float: _encode_table_float,
        str: _encode_table_str,
        bytes: _encode_table_bytes,
        bytearray: _encode_table_bytes,
        Decimal: _encode_table_decimal,
        datetime.datetime: _encode_table_datetime,
        type(None): _encode_table_none,
    }
)


def _find_table_encoder(value: Any) -> _ValueEncoder:
    for base, encoder in _TABLE_ENCODERS_BY_TYPE.items():
        if isinstance(value, base):
            return encoder
    raise exception.EncodeError(
        f"unsupported field-table value type {type(value).__name__}: {value!r}"
    )


def encode_table_value(out: bytearray, value: Any, depth: int = 0) -> None:
    """Append one tagged field-table value."""
    encoder = _TABLE_ENCODERS_BY_TYPE.get(type(value)) or _find_table_encoder(value)
    encoder(out, value, depth)


def encode_table(out: bytearray, table: _Table, depth: int = 0) -> None:
    """Append a field table: 32-bit byte-length prefix + shortstr/value pairs."""
    size_offset = len(out)
    out += b"\x00\x00\x00\x00"
    for key, value in table.items():
        if not isinstance(key, str):
            raise exception.EncodeError(
                f"field-table keys should be strings, got {type(key).__name__}: {key!r}"
            )
        encoded = key.encode("utf-8", "surrogateescape")
        size = len(encoded)
        if size > _SHORTSTR_MAX_LEN:
            raise _shortstr_too_long(key)
        out.append(size)
        out += encoded
        encoder = _TABLE_ENCODERS_BY_TYPE.get(type(value)) or _find_table_encoder(value)
        encoder(out, value, depth)
    _PACK_LONG_INTO(out, size_offset, len(out) - size_offset - 4)


def decode_shortstr(payload: _DecodeBuffer, offset: int) -> tuple[str, int]:
    """Read a short string and return its value and the next byte offset.

    Memoryviews must be C-contiguous. Offsets count bytes.
    Surrogateescape preserves the original octets on re-encoding.
    """
    if isinstance(payload, memoryview):
        with payload.cast("B") as octets:
            return _decode_shortstr(octets, offset)
    return _decode_shortstr(payload, offset)


def _decode_shortstr(payload: _Payload, offset: int) -> tuple[str, int]:
    try:
        length = payload[offset]
    except IndexError as error:
        raise exception.FrameError("short string extends past the end of the frame") from error
    offset += 1
    end = offset + length
    if end > len(payload):
        raise exception.FrameError("short string extends past the end of the frame")
    return str(payload[offset:end], "utf-8", "surrogateescape"), end


def decode_longstr(payload: _DecodeBuffer, offset: int) -> tuple[bytes, int]:
    """Read a long string and return its raw bytes and the next byte offset.

    Memoryviews must be C-contiguous. Offsets count bytes.
    """
    if isinstance(payload, memoryview):
        with payload.cast("B") as octets:
            return _decode_longstr(octets, offset)
    return _decode_longstr(payload, offset)


def _decode_longstr(payload: _Payload, offset: int) -> tuple[bytes, int]:
    try:
        (length,) = _UNPACK_LONG(payload, offset)
    except struct.error as error:
        raise exception.FrameError("long string extends past the end of the frame") from error
    offset += 4
    end = offset + length
    if end > len(payload):
        raise exception.FrameError("long string extends past the end of the frame")
    return bytes(payload[offset:end]), end


def decode_timestamp(payload: _DecodeBuffer, offset: int) -> tuple[datetime.datetime | None, int]:
    """Read a 64-bit POSIX timestamp.

    Memoryviews must be C-contiguous. Offsets count bytes.
    Wire values outside the datetime range decode as None.
    """
    if isinstance(payload, memoryview):
        with payload.cast("B") as octets:
            return _decode_timestamp(octets, offset)
    return _decode_timestamp(payload, offset)


def _decode_timestamp(payload: _Payload, offset: int) -> tuple[datetime.datetime | None, int]:
    try:
        (posix,) = _UNPACK_LONG_LONG(payload, offset)
    except struct.error as error:
        raise exception.FrameError("timestamp extends past the end of the frame") from error
    try:
        return _EPOCH + _TIMEDELTA(0, posix), offset + 8
    except OverflowError:
        logging.getLogger(__name__).debug(
            "discarding out-of-range timestamp %d from inbound message", posix
        )
        return None, offset + 8


# Field-table values: fixed-size readers leave overruns to their container's end check.
def _decode_bool(payload: _Payload, offset: int, end: int, depth: int) -> tuple[bool, int]:
    return payload[offset] != 0, offset + 1


def _decode_int8(payload: _Payload, offset: int, end: int, depth: int) -> tuple[int, int]:
    octet = payload[offset]
    return (octet - 256 if octet > 127 else octet), offset + 1


def _decode_uint8(payload: _Payload, offset: int, end: int, depth: int) -> tuple[int, int]:
    return payload[offset], offset + 1


def _decode_int16(payload: _Payload, offset: int, end: int, depth: int) -> tuple[int, int]:
    return _UNPACK_SHORT_SIGNED(payload, offset)[0], offset + 2


def _decode_uint16(payload: _Payload, offset: int, end: int, depth: int) -> tuple[int, int]:
    return _UNPACK_SHORT(payload, offset)[0], offset + 2


def _decode_int32(payload: _Payload, offset: int, end: int, depth: int) -> tuple[int, int]:
    return _UNPACK_LONG_SIGNED(payload, offset)[0], offset + 4


def _decode_uint32(payload: _Payload, offset: int, end: int, depth: int) -> tuple[int, int]:
    return _UNPACK_LONG(payload, offset)[0], offset + 4


def _decode_int64(payload: _Payload, offset: int, end: int, depth: int) -> tuple[int, int]:
    return _UNPACK_LONG_LONG_SIGNED(payload, offset)[0], offset + 8


def _decode_float(payload: _Payload, offset: int, end: int, depth: int) -> tuple[float, int]:
    return _UNPACK_FLOAT(payload, offset)[0], offset + 4


def _decode_double(payload: _Payload, offset: int, end: int, depth: int) -> tuple[float, int]:
    return _UNPACK_DOUBLE(payload, offset)[0], offset + 8


def _decode_decimal(payload: _Payload, offset: int, end: int, depth: int) -> tuple[Decimal, int]:
    scale, unscaled = _UNPACK_DECIMAL(payload, offset)
    sign, digits, _ = Decimal(unscaled).as_tuple()
    return Decimal((sign, digits, -scale)), offset + 5


def _decode_string(payload: _Payload, offset: int, end: int, depth: int) -> tuple[str, int]:
    (length,) = _UNPACK_LONG(payload, offset)
    offset += 4
    stop = offset + length
    if stop > end:
        raise exception.FrameError("long string extends past the end of the frame")
    return str(payload[offset:stop], "utf-8", "surrogateescape"), stop


def _decode_bytes(payload: _Payload, offset: int, end: int, depth: int) -> tuple[bytes, int]:
    (length,) = _UNPACK_LONG(payload, offset)
    offset += 4
    stop = offset + length
    if stop > end:
        raise exception.FrameError("long string extends past the end of the frame")
    return bytes(payload[offset:stop]), stop


def _decode_table_timestamp(
    payload: _Payload, offset: int, end: int, depth: int
) -> tuple[datetime.datetime | None, int]:
    return _decode_timestamp(payload, offset)


def _decode_void(payload: _Payload, offset: int, end: int, depth: int) -> tuple[None, int]:
    return None, offset


def _decode_unknown(payload: _Payload, offset: int, end: int, depth: int) -> tuple[Any, int]:
    raise exception.FrameError(f"unknown field-table value tag {chr(payload[offset - 1])!r}")


def _decode_nested_table(
    payload: _Payload, offset: int, end: int, depth: int
) -> tuple[dict[str, Any], int]:
    if depth >= MAX_TABLE_DEPTH:
        raise exception.FrameError(_TOO_DEEP)
    return _decode_field_table(payload, offset, end, depth + 1)


def _decode_array(payload: _Payload, offset: int, end: int, depth: int) -> tuple[list[Any], int]:
    if depth >= MAX_TABLE_DEPTH:
        raise exception.FrameError(_TOO_DEEP)
    depth += 1
    (length,) = _UNPACK_LONG(payload, offset)
    offset += 4
    stop = offset + length
    if stop > end:
        raise exception.FrameError("field table or array extends past its enclosing payload")
    values: list[Any] = []
    while offset < stop:
        value, offset = _VALUE_DECODERS[payload[offset]](payload, offset + 1, stop, depth)
        values.append(value)
    if offset != stop:
        raise exception.FrameError("field-table value overruns its enclosing array")
    return values, offset


def _decode_field_table(
    payload: _Payload, offset: int, end: int, depth: int
) -> tuple[dict[str, Any], int]:
    (length,) = _UNPACK_LONG(payload, offset)
    offset += 4
    stop = offset + length
    if stop > end:
        raise exception.FrameError("field table or array extends past its enclosing payload")
    table: dict[str, Any] = {}
    while offset < stop:
        key_start = offset + 1
        offset = key_start + payload[offset]
        key = str(payload[key_start:offset], "utf-8", "surrogateescape")
        table[key], offset = _VALUE_DECODERS[payload[offset]](payload, offset + 1, stop, depth)
    if offset != stop:
        raise exception.FrameError("field-table entry overruns its enclosing table")
    return table, offset


_TABLE_DECODERS_BY_TAG: frozendict[str, _ValueDecoder] = frozendict(
    {
        "t": _decode_bool,
        "b": _decode_int8,
        "B": _decode_uint8,
        "s": _decode_int16,
        "u": _decode_uint16,
        "I": _decode_int32,
        "i": _decode_uint32,
        "l": _decode_int64,
        "f": _decode_float,
        "d": _decode_double,
        "D": _decode_decimal,
        "S": _decode_string,
        "x": _decode_bytes,
        "T": _decode_table_timestamp,
        "V": _decode_void,
        "F": _decode_nested_table,
        "A": _decode_array,
    }
)

# Indexed by tag octet, so dispatch is a single subscript.
_VALUE_DECODERS: tuple[_ValueDecoder, ...] = tuple(
    _TABLE_DECODERS_BY_TAG.get(chr(tag), _decode_unknown) for tag in range(256)
)

_TRUNCATION_ERRORS = (struct.error, IndexError)


def decode_table_value(payload: _DecodeBuffer, offset: int, depth: int = 0) -> tuple[Any, int]:
    """Read one tagged field-table value and return it with the next byte offset.

    Memoryviews must be C-contiguous. Offsets count bytes.
    """
    try:
        if isinstance(payload, memoryview):
            with payload.cast("B") as octets:
                return _VALUE_DECODERS[octets[offset]](octets, offset + 1, len(octets), depth)
        return _VALUE_DECODERS[payload[offset]](payload, offset + 1, len(payload), depth)
    except _TRUNCATION_ERRORS as error:
        raise exception.FrameError("field-table value is truncated") from error


def decode_table(payload: _DecodeBuffer, offset: int, depth: int = 0) -> tuple[dict[str, Any], int]:
    """Read a field table and return it with the next byte offset.

    Memoryviews must be C-contiguous. Offsets count bytes.
    """
    try:
        if isinstance(payload, memoryview):
            with payload.cast("B") as octets:
                return _decode_field_table(octets, offset, len(octets), depth)
        return _decode_field_table(payload, offset, len(payload), depth)
    except _TRUNCATION_ERRORS as error:
        raise exception.FrameError("field table is truncated") from error
