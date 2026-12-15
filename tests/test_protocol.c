/**
 * @file test_protocol.c
 * @brief Unit tests for NMQ Protocol v1 wire format.
 */

#include "../src/network/protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#if defined(_WIN32) || defined(_WIN64)
#include "../include/win_compat.h"
#else
#include <arpa/inet.h>
#include <endian.h>
#endif
#include <assert.h>

int main(void) {
    printf("==================================================\n");
    printf("  RUNNING UNIT TESTS: Wire Protocol v1\n");
    printf("==================================================\n\n");

    nmq_header_t hdr;
    protocol_create_header(&hdr, NMQ_MSG_PUBLISH, NMQ_FLAG_PRIORITY_HIGH, 128, 9999);

    assert(hdr.magic[0] == NMQ_MAGIC_0);
    assert(hdr.magic[1] == NMQ_MAGIC_1);
    assert(hdr.magic[2] == NMQ_MAGIC_2);
    assert(hdr.version == NMQ_PROTOCOL_VERSION);
    assert(hdr.msg_type == NMQ_MSG_PUBLISH);
    assert(hdr.flags == NMQ_FLAG_PRIORITY_HIGH);
    assert(ntohl(hdr.payload_len) == 128);
    assert(be64toh(hdr.msg_id) == 9999);
    printf("[TEST 1] protocol_create_header() passed.\n");

    uint8_t buffer[NMQ_HEADER_SIZE];
    protocol_encode_header(&hdr, buffer);
    printf("[TEST 2] protocol_encode_header() passed (22 bytes packed).\n");

    nmq_header_t decoded;
    int res = protocol_decode_header(buffer, &decoded);
    assert(res == 0);
    assert(be64toh(decoded.msg_id) == 9999);
    assert(ntohl(decoded.payload_len) == 128);
    assert(decoded.msg_type == NMQ_MSG_PUBLISH);
    printf("[TEST 3] protocol_decode_header() round-trip verified.\n");

    /* Validate corruption rejection */
    buffer[0] = 0x00; /* Corrupt magic byte */
    res = protocol_decode_header(buffer, &decoded);
    assert(res != 0);
    printf("[TEST 4] Magic byte corruption detection passed.\n");

    printf("\nAll Wire Protocol unit tests PASSED successfully!\n");
    return 0;
}
