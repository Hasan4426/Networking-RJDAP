from Protocol import (
    split_payload,
    reassemble_payload,
    FragmentationFlag,
    create_packet,
    decode_packet,
    MAX_PACKET_SIZE
)

# Test 1: Small payload
small_payload = b"hello"

small_fragments = split_payload(small_payload)

print("Small payload:")
print("Fragment count:", len(small_fragments))
print("Flag:", small_fragments[0][0].name)

# Test 2: Large payload
original = b"A" * 1000

fragments = split_payload(original)

print("\nLarge payload:")
print("Fragment count:", len(fragments))
print("Fragment sizes:", [len(item[1]) for item in fragments])

# Test 3: Reassemble in reverse order
fragment_payloads = [
    item[1] for item in fragments[::-1]
]

reconstructed = reassemble_payload(fragment_payloads)

print("Original size:", len(original))
print("Reconstructed size:", len(reconstructed))
print("Match:", original == reconstructed)

# Test 4: Create and decode a normal packet
packet = create_packet(
    3, 1, 1, 1, small_payload,
    FragmentationFlag.NOT_FRAGMENTED
)

decoded = decode_packet(packet)

print("\nNormal packet:")
print("Packet size:", len(packet))
print("Flag:", decoded[5].name)
print("Payload:", decoded[6])

# Test 5: Create and decode a fragmented packet
flag, fragment_payload = fragments[0]

packet = create_packet(
    3, 1, 1, 1, fragment_payload, flag
)

decoded = decode_packet(packet)

print("\nFragmented packet:")
print("Packet size:", len(packet))
print("Flag:", decoded[5].name)
print("Within 512 bytes:", len(packet) <= MAX_PACKET_SIZE)