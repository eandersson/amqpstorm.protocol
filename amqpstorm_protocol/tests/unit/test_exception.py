import unittest

from amqpstorm_protocol import encoding
from amqpstorm_protocol import exception
from amqpstorm_protocol import framing


class HierarchyTests(unittest.TestCase):
    """One base class catches everything the library raises."""

    def test_every_error_is_a_protocol_error(self):
        for error_class in (
            exception.FrameError,
            exception.EncodeError,
            exception.ProtocolVersionError,
        ):
            with self.subTest(error_class=error_class.__name__):
                self.assertIsSubclass(error_class, exception.ProtocolError)

    def test_encode_error_is_a_value_error(self):
        self.assertIsSubclass(exception.EncodeError, ValueError)

    def test_frame_error_is_not_a_value_error(self):
        self.assertNotIsSubclass(exception.FrameError, ValueError)


class ProtocolVersionErrorTests(unittest.TestCase):
    """The broker's counter-offer is kept as data, not only as message text."""

    def test_version_is_exposed_as_a_tuple(self):
        error = exception.ProtocolVersionError((0, 9, 1))
        self.assertEqual((0, 9, 1), error.version)

    def test_message_names_the_version_the_broker_speaks(self):
        error = exception.ProtocolVersionError((1, 0, 0))
        self.assertEqual(
            "broker rejected the protocol version: server speaks AMQP 1.0-0", str(error)
        )

    def test_parser_reports_the_version_from_the_rejecting_header(self):
        parser = framing.FrameParser(lambda channel_id, value: None, 131_072)
        with self.assertRaises(exception.ProtocolVersionError) as context:
            parser.feed(b"AMQP\x00\x00\x09\x01")
        self.assertEqual((0, 9, 1), context.exception.version)


class RaisedTypeTests(unittest.TestCase):
    """Inbound problems are frame errors; outbound ones are encode errors."""

    def test_truncated_inbound_string_raises_frame_error(self):
        with self.assertRaises(exception.FrameError):
            encoding.decode_shortstr(b"\x05ab", 0)

    def test_unencodable_outbound_value_raises_encode_error(self):
        with self.assertRaises(exception.EncodeError):
            encoding.encode_table(bytearray(), {"key": object()})


if __name__ == "__main__":
    unittest.main()
