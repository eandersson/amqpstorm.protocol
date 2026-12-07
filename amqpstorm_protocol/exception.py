class ProtocolError(Exception):
    """Base error for everything raised by this library."""

    __slots__ = ()


class FrameError(ProtocolError):
    """Received bytes violate AMQP 0-9-1 framing or field encoding."""

    __slots__ = ()


class EncodeError(ProtocolError, ValueError):
    """A value cannot be represented in the AMQP 0-9-1 wire format."""

    __slots__ = ()


class ProtocolVersionError(ProtocolError):
    """The broker answered the protocol header with its own, unsupported version."""

    __slots__ = ("version",)

    def __init__(self, version: tuple[int, int, int]) -> None:
        major, minor, revision = version
        super().__init__(
            f"broker rejected the protocol version: server speaks AMQP {major}.{minor}-{revision}"
        )
        self.version = version
