import struct
import zlib
from enum import IntEnum

Max_Packet_Size=512
VERSION=1
Header_Format="!BBIHBBI"
Header_Size=struct.calcsize(Header_Format)
Max_Payload_Size=Max_Packet_Size-Header_Size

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
MAX_FRAG_DATA_SIZE=Max_Payload_Size-FRAG_HEADER_SIZE

def calculate_checksum(payload: bytes)->int:
    return zlib.crc32(payload) & 0xFFFFFFFF

def create_packet(message_type,Task_id,worker_id,attempt_num,payload=b"" ,fragmentation_flag=FragmentationFlag.NOT_FRAGMENTED):

    if not isinstance(payload,bytes):
        raise TypeError("Payload must be bytes")

    if len(payload)>Max_Payload_Size:
        raise ValueError(f"Payload exceeds {Max_Payload_Size} bytes")

    checksum=calculate_checksum(payload)

    header= struct.pack(Header_Format, VERSION,int(message_type),Task_id,worker_id,attempt_num,int(fragmentation_flag),checksum)

    return header+ payload

def decode_packet(packet):
    if len(packet) < Header_Size:
        raise ValueError("Packet is too short")

    if len(packet) > Max_Packet_Size:
        raise ValueError("packet exceeds 512 bytes")

    header=packet[:Header_Size]
    payload=packet[Header_Size:]

    (version,message_type, Task_id, worker_id, attempt_num,fragmentation_flag, received_checksum)=struct.unpack(Header_Format,header)

    if version != VERSION:
        raise ValueError(f"Unsupported protocol version: {version}")

    message_type=MessageTypes(message_type)
    fragmentation_flag = FragmentationFlag(fragmentation_flag)

    expected_checksum=calculate_checksum(payload)

    if received_checksum != expected_checksum:
        raise ValueError("checksum mismatch")

    return(version, message_type, Task_id, worker_id, attempt_num,fragmentation_flag, payload)


def split_payload(payload: bytes) -> list[bytes]:
    if not isinstance(payload, bytes):
        raise TypeError("Payload must be bytes")
    if len(payload) <= Max_Payload_Size:
        return [(FragmentationFlag.NOT_FRAGMENTED, payload)]

    total_fragments=max(1,(len(payload)+MAX_FRAG_DATA_SIZE-1)//MAX_FRAG_DATA_SIZE)

    if total_fragments > 65535:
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

def get_fragment_info(fragment: bytes):
    if len(fragment) < FRAG_HEADER_SIZE:
        raise ValueError("Fragment is too short")

    index, total = struct.unpack(
        FRAG_FORMAT,
        fragment[:FRAG_HEADER_SIZE]
    )

    if total == 0 or index >= total:
        raise ValueError("Invalid fragment index or total")

    fragment_data = fragment[FRAG_HEADER_SIZE:]

    if len(fragment_data) > MAX_FRAG_DATA_SIZE:
        raise ValueError("Fragment data exceeds maximum size")

    return index, total

def reassemble_payload(fragments: list[bytes]) -> bytes:
        if not fragments:
            raise ValueError("No fragments received")

        pieces={}
        expected_total = None

        for fragment in fragments:
            if len(fragment)< FRAG_HEADER_SIZE:
                raise ValueError("Fragment is too short")
            index,total=struct.unpack(FRAG_FORMAT,fragment[:FRAG_HEADER_SIZE])
            fragment_data = fragment[FRAG_HEADER_SIZE:]

            if total == 0 or index >= total:
                raise ValueError("Invalid fragment index or total")

            if len(fragment_data) > MAX_FRAG_DATA_SIZE:
                raise ValueError("Fragment data exceeds maximum size")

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

        return b"".join(pieces[index] for index in range(expected_total))
