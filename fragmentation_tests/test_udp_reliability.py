
import socket
import struct
import time
import unittest

from server import receive_message
from Protocol import (
    MessageTypes,
    FragmentationFlag,
    split_payload,
    create_packet,
    FRAG_FORMAT,
    FRAG_HEADER_SIZE,
)


class TestUDPReliability(unittest.TestCase):

    def setUp(self):
        self.receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.receiver.bind(("127.0.0.1", 0))
        self.sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.address = self.receiver.getsockname()

    def tearDown(self):
        self.receiver.close()
        self.sender.close()

    def send_fragment(self, fragment):
        flag, payload = fragment
        packet = create_packet(
            MessageTypes.TASK_RESULT,
            1, 1, 1,
            payload,
            flag
        )
        self.sender.sendto(packet, self.address)

    def send_fragments(self, fragments):
        for fragment in fragments:
            self.send_fragment(fragment)

    def receive(self, timeout=1):
        return receive_message(
            self.receiver,
            time.monotonic() + timeout
        )

    def test_duplicate_fragment(self):
        original = b"A" * 1000
        fragments = split_payload(original)

        # Send fragment 1 twice, then the remaining fragments.
        self.send_fragment(fragments[0])
        self.send_fragment(fragments[0])
        self.send_fragments(fragments[1:])

        message, address = self.receive()

        self.assertEqual(message[6], original)
        print("\nPASS: Identical duplicate fragment ignored.")

    def test_conflicting_duplicate_fragment(self):
        original = b"A" * 1000
        fragments = split_payload(original)

        first_payload = fragments[0][1]
        index, total = struct.unpack(
            FRAG_FORMAT,
            first_payload[:FRAG_HEADER_SIZE]
        )

        # Create a different fragment with the same index.
        changed_data = b"Z" * (
            len(first_payload) - FRAG_HEADER_SIZE
        )

        conflicting_payload = (
            struct.pack(FRAG_FORMAT, index, total)
            + changed_data
        )

        conflicting_fragment = (
            FragmentationFlag.FRAGMENTED,
            conflicting_payload
        )

        self.send_fragment(fragments[0])
        self.send_fragment(conflicting_fragment)
        self.send_fragments(fragments[1:])

        message, address = self.receive()

        self.assertEqual(message[6], original)
        print("\nPASS: Conflicting duplicate was ignored.")

    def test_missing_fragment(self):
        original = b"A" * 1000
        fragments = split_payload(original)

        # Send only the first fragment.
        self.send_fragment(fragments[0])

        with self.assertRaises(TimeoutError):
            self.receive(timeout=0.3)

        print("\nPASS: Missing fragment caused a timeout.")

    def test_corrupted_checksum(self):
        original = b"A" * 1000
        fragments = split_payload(original)

        flag, payload = fragments[0]

        packet = bytearray(
            create_packet(
                MessageTypes.TASK_RESULT,
                1, 1, 1,
                payload,
                flag
            )
        )

        # Change packet data without updating its checksum.
        packet[-1] ^= 0xFF

        self.sender.sendto(bytes(packet), self.address)

        # Send the valid fragments afterwards.
        self.send_fragments(fragments)

        message, address = self.receive()

        self.assertEqual(message[6], original)
        print("\nPASS: Corrupted packet was dropped.")

    def test_out_of_order_fragments(self):
        original = b"A" * 1000
        fragments = split_payload(original)

        self.send_fragments(list(reversed(fragments)))

        message, address = self.receive()

        self.assertEqual(message[6], original)
        print("\nPASS: Out-of-order fragments reassembled.")

    def test_oversized_packet(self):
        # 513 bytes exceeds the maximum packet size.
        self.sender.sendto(
            b"A" * 513,
            self.address
        )

        # Send a valid packet afterwards.
        valid_packet = create_packet(
            MessageTypes.TASK_RESULT,
            1, 1, 1,
            b"123"
        )

        self.sender.sendto(valid_packet, self.address)

        message, address = self.receive()

        self.assertEqual(message[6], b"123")
        print("\nPASS: Oversized packet was dropped.")


if __name__ == "__main__":
    unittest.main(verbosity=2)
