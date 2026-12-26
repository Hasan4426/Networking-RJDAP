import struct
import zlib
from enum import IntEnum

MAX_PACKET_SIZE = 512
VERSION = 1
HEADER_FORMAT = "!BBIHBBI"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
MAX_PAYLOAD_SIZE = MAX_PACKET_SIZE - HEADER_SIZE

class MessageTypes(IntEnum):
    WORKER_JOIN=1
    HEARTBEAT=2
    TASK_DISPATCH=3
    TASK_RESULT=4
    ACK_RESULT=5
    SHUTDOWN = 6

class FragmentationFlag(IntEnum):
    NOT_FRAGMENTED = 0
    FRAGMENTED = 1

FRAG_FORMAT="!HH"
FRAG_HEADER_SIZE=struct.calcsize(FRAG_FORMAT)
MAX_FRAG_DATA_SIZE=MAX_PAYLOAD_SIZE-FRAG_HEADER_SIZE
MAX_FRAGMENTS=65535

def calculate_checksum(payload: bytes)->int:  # CRC32 integrity checksum
    return zlib.crc32(payload) & 0xFFFFFFFF

def create_packet(message_type,Task_id,worker_id,attempt_num,payload=b"" ,fragmentation_flag=FragmentationFlag.NOT_FRAGMENTED):  # pack 14B header + CRC32

    if not isinstance(payload,bytes):
        raise TypeError("Payload must be bytes")

    if len(payload)>MAX_PAYLOAD_SIZE:
        raise ValueError(f"Payload exceeds {MAX_PAYLOAD_SIZE} bytes")

    message_type = MessageTypes(message_type)
    fragmentation_flag = FragmentationFlag(fragmentation_flag)

    checksum=calculate_checksum(payload)

    header= struct.pack(HEADER_FORMAT, VERSION,int(message_type),Task_id,worker_id,attempt_num,int(fragmentation_flag),checksum)

    return header+ payload

def decode_packet(packet):  # unpack header, validate 512B limit, version & CRC32 corruption check
    if not isinstance(packet, bytes):
        raise TypeError("Packet must be bytes")

    if len(packet) < HEADER_SIZE:
        raise ValueError("Packet is too short")

    if len(packet) > MAX_PACKET_SIZE:
        raise ValueError("packet exceeds 512 bytes")

    header=packet[:HEADER_SIZE]
    payload=packet[HEADER_SIZE:]

    (version,message_type, Task_id, worker_id, attempt_num,fragmentation_flag, received_checksum)=struct.unpack(HEADER_FORMAT,header)

    if version != VERSION:
        raise ValueError(f"Unsupported protocol version: {version}")

    message_type=MessageTypes(message_type)
    fragmentation_flag = FragmentationFlag(fragmentation_flag)

    expected_checksum=calculate_checksum(payload)

    if received_checksum != expected_checksum:
        raise ValueError("Checksum mismatch")

    return(version, message_type, Task_id, worker_id, attempt_num,fragmentation_flag, payload)


def split_payload(payload: bytes) -> list[tuple[FragmentationFlag, bytes]]:  # fragmentation: split payload > 498B into 494B chunks
    if not isinstance(payload, bytes):
        raise TypeError("Payload must be bytes")
    if len(payload) <= MAX_PAYLOAD_SIZE:
        return [(FragmentationFlag.NOT_FRAGMENTED, payload)]

    total_fragments=max(1,(len(payload)+MAX_FRAG_DATA_SIZE-1)//MAX_FRAG_DATA_SIZE)

    if total_fragments > MAX_FRAGMENTS:
        raise ValueError("Payload requires too many fragments")

    fragments = []

    for index in range(total_fragments):
        start=index*MAX_FRAG_DATA_SIZE
        end=start+MAX_FRAG_DATA_SIZE

        fragment_data=payload[start:end]

        fragment_header=struct.pack(FRAG_FORMAT,index,total_fragments)
        fragment_payload = fragment_header + fragment_data
        fragments.append((FragmentationFlag.FRAGMENTED,fragment_payload))

    return fragments

def get_fragment_info(fragment: bytes):  # parse 4B fragment header (index, total)
    if not isinstance(fragment, bytes):
        raise TypeError("Fragment must be bytes")

    if len(fragment) <= FRAG_HEADER_SIZE:
        raise ValueError("Fragment is too short")

    if len(fragment) > MAX_PAYLOAD_SIZE:
        raise ValueError("Fragment exceeds maximum packet payload")

    index, total = struct.unpack(FRAG_FORMAT,fragment[:FRAG_HEADER_SIZE])

    if total <2 or index >= total:
        raise ValueError("Invalid fragment index or total")

    fragment_data = fragment[FRAG_HEADER_SIZE:]

    if len(fragment_data) > MAX_FRAG_DATA_SIZE:
        raise ValueError("Fragment data exceeds maximum size")

    return index, total

def reassemble_payload(fragments: list[bytes]) -> bytes:  # out-of-order fragment reassembly & malformed/conflict check
        if not fragments:
            raise ValueError("No fragments received")

        pieces={}
        expected_total = None

        for fragment in fragments:

            index, total = get_fragment_info(fragment)

            fragment_data = fragment[FRAG_HEADER_SIZE:]

            if expected_total is None:
                expected_total = total
            elif total != expected_total:
                raise ValueError("Inconsistent fragment counts")

            if index in pieces:
                if pieces[index] != fragment_data:
                    raise ValueError("Conflicting duplicate fragment")
                continue

            pieces[index] = fragment_data

        if len(pieces) != expected_total:
                raise ValueError("Missing fragments")

        for index in range(expected_total - 1):
            if len(pieces[index]) != MAX_FRAG_DATA_SIZE:
                raise ValueError("Invalid fragment size")

        return b"".join(pieces[index] for index in range(expected_total))
