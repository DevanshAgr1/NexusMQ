/**
 * @file protocol.c
 * @brief NMQ Protocol v1 — serialization, deserialization, and validation.
 *
 * Implementation notes:
 * - All multi-byte fields are stored in network byte order (big-endian).
 * - CRC32 uses the standard polynomial 0xEDB88320 (reflected).
 * - The checksum covers header bytes [0..17] (everything except the checksum
 *   field itself) concatenated with the payload.
 */

#include "protocol.h"

#include <stdlib.h>
#include <string.h>
#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#else
#include <arpa/inet.h>   /* htonl, ntohl, htons, ntohs */
#include <endian.h>
#endif
#include <stdio.h>

/* ---------------------------------------------------------------------------
 * CRC32 lookup table (generated from polynomial 0xEDB88320)
 * --------------------------------------------------------------------------- */

static uint32_t crc32_table[256];
static bool     crc32_table_initialized = false;

/**
 * Build the CRC32 lookup table on first use.
 *
 * The CRC32 algorithm works by processing one byte at a time through a
 * 256-entry table.  Each entry encodes the remainder for a single byte value,
 * which lets us replace bit-by-bit division with a table lookup.
 */
static void crc32_init_table(void)
{
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t crc = i;
        for (int j = 0; j < 8; j++) {
            if (crc & 1)
                crc = (crc >> 1) ^ 0xEDB88320;
            else
                crc >>= 1;
        }
        crc32_table[i] = crc;
    }
    crc32_table_initialized = true;
}

/**
 * Compute CRC32 over a byte buffer.
 */
uint32_t protocol_crc32(const uint8_t *data, size_t len)
{
    if (!crc32_table_initialized) {
        crc32_init_table();
    }

    uint32_t crc = 0xFFFFFFFF;
    for (size_t i = 0; i < len; i++) {
        uint8_t idx = (crc ^ data[i]) & 0xFF;
        crc = (crc >> 8) ^ crc32_table[idx];
    }
    return crc ^ 0xFFFFFFFF;
}

/* ---------------------------------------------------------------------------
 * Header creation
 * --------------------------------------------------------------------------- */

void protocol_create_header(nmq_header_t *hdr,
                            nmq_msg_type_t msg_type,
                            uint8_t flags,
                            uint32_t payload_len,
                            uint64_t msg_id)
{
    if (!hdr) return;

    /* Magic bytes */
    hdr->magic[0] = NMQ_MAGIC_0;
    hdr->magic[1] = NMQ_MAGIC_1;
    hdr->magic[2] = NMQ_MAGIC_2;

    hdr->version     = NMQ_PROTOCOL_VERSION;
    hdr->msg_type    = (uint8_t)msg_type;
    hdr->flags       = flags;

    /*
     * Multi-byte fields are stored in network byte order so that peers
     * with different endianness can communicate without ambiguity.
     */
    hdr->payload_len = htonl(payload_len);
    hdr->msg_id      = htobe64(msg_id);

    /* Checksum is computed later during encode (needs payload data). */
    hdr->checksum    = 0;
}

/* ---------------------------------------------------------------------------
 * Internal: compute checksum over header[0..17] + payload
 *
 * The checksum field lives at bytes [18..21] in the 22-byte header, so we
 * hash everything before it plus the payload.
 * --------------------------------------------------------------------------- */

static uint32_t compute_frame_checksum(const nmq_header_t *hdr,
                                       const uint8_t *payload,
                                       uint32_t payload_len)
{
    /*
     * We checksum:
     *   - header bytes 0 through 17 (18 bytes, everything before checksum)
     *   - the payload
     */
    const uint8_t *hdr_bytes = (const uint8_t *)hdr;
    const size_t hdr_check_len = 18; /* offsetof(nmq_header_t, checksum) */

    if (!crc32_table_initialized) {
        crc32_init_table();
    }

    uint32_t crc = 0xFFFFFFFF;

    /* Hash the header prefix (before checksum field) */
    for (size_t i = 0; i < hdr_check_len; i++) {
        uint8_t idx = (crc ^ hdr_bytes[i]) & 0xFF;
        crc = (crc >> 8) ^ crc32_table[idx];
    }

    /* Hash the payload */
    for (uint32_t i = 0; i < payload_len; i++) {
        uint8_t idx = (crc ^ payload[i]) & 0xFF;
        crc = (crc >> 8) ^ crc32_table[idx];
    }

    return crc ^ 0xFFFFFFFF;
}

/* ---------------------------------------------------------------------------
 * Encode (serialize) a frame into a contiguous wire buffer
 * --------------------------------------------------------------------------- */

nmq_proto_status_t protocol_encode(const nmq_frame_t *frame,
                                   uint8_t **out_buf,
                                   size_t *out_len)
{
    if (!frame || !out_buf || !out_len) {
        return NMQ_PROTO_ERR_SHORT;
    }

    uint32_t payload_len = ntohl(frame->header.payload_len);

    if (payload_len > NMQ_MAX_PAYLOAD) {
        return NMQ_PROTO_ERR_TOO_LARGE;
    }

    size_t total = NMQ_HEADER_SIZE + payload_len;
    uint8_t *buf = (uint8_t *)malloc(total);
    if (!buf) {
        return NMQ_PROTO_ERR_NOMEM;
    }

    /* Copy header into wire buffer */
    nmq_header_t hdr = frame->header;

    /* Compute checksum over the header prefix + payload */
    uint32_t cksum = compute_frame_checksum(&hdr,
                                            frame->payload,
                                            payload_len);
    hdr.checksum = htonl(cksum);

    memcpy(buf, &hdr, NMQ_HEADER_SIZE);

    /* Copy payload */
    if (payload_len > 0 && frame->payload) {
        memcpy(buf + NMQ_HEADER_SIZE, frame->payload, payload_len);
    }

    *out_buf = buf;
    *out_len = total;
    return NMQ_PROTO_OK;
}

/* ---------------------------------------------------------------------------
 * Decode (deserialize) a wire buffer into a frame
 * --------------------------------------------------------------------------- */

nmq_proto_status_t protocol_decode(const uint8_t *buf,
                                   size_t buf_len,
                                   nmq_frame_t *frame)
{
    if (!buf || !frame) {
        return NMQ_PROTO_ERR_SHORT;
    }

    if (buf_len < NMQ_HEADER_SIZE) {
        return NMQ_PROTO_ERR_SHORT;
    }

    /* Copy the header from the wire buffer */
    memcpy(&frame->header, buf, NMQ_HEADER_SIZE);

    /* Validate magic bytes */
    if (frame->header.magic[0] != NMQ_MAGIC_0 ||
        frame->header.magic[1] != NMQ_MAGIC_1 ||
        frame->header.magic[2] != NMQ_MAGIC_2) {
        return NMQ_PROTO_ERR_MAGIC;
    }

    /* Validate version */
    if (frame->header.version != NMQ_PROTOCOL_VERSION) {
        return NMQ_PROTO_ERR_VERSION;
    }

    /* Validate message type */
    uint8_t mt = frame->header.msg_type;
    if (mt < NMQ_MSG_PUBLISH || mt > NMQ_MSG_PONG) {
        return NMQ_PROTO_ERR_MSGTYPE;
    }

    uint32_t payload_len = ntohl(frame->header.payload_len);

    if (payload_len > NMQ_MAX_PAYLOAD) {
        return NMQ_PROTO_ERR_TOO_LARGE;
    }

    /* Check that the buffer contains the full payload */
    if (buf_len < NMQ_HEADER_SIZE + payload_len) {
        return NMQ_PROTO_ERR_SHORT;
    }

    /* Allocate and copy payload */
    frame->payload     = NULL;
    frame->payload_cap = 0;

    if (payload_len > 0) {
        frame->payload = (uint8_t *)malloc(payload_len);
        if (!frame->payload) {
            return NMQ_PROTO_ERR_NOMEM;
        }
        memcpy(frame->payload, buf + NMQ_HEADER_SIZE, payload_len);
        frame->payload_cap = payload_len;
    }

    /* Verify checksum */
    uint32_t received_cksum = ntohl(frame->header.checksum);

    /*
     * Zero out the checksum field in our copy before computing, since the
     * checksum was computed with that field set to zero.
     */
    nmq_header_t hdr_copy = frame->header;
    hdr_copy.checksum = 0;

    uint32_t computed = compute_frame_checksum(&hdr_copy,
                                               frame->payload,
                                               payload_len);

    if (computed != received_cksum) {
        free(frame->payload);
        frame->payload = NULL;
        return NMQ_PROTO_ERR_CHECKSUM;
    }

    return NMQ_PROTO_OK;
}

/* ---------------------------------------------------------------------------
 * Validate (quick header-only check)
 * --------------------------------------------------------------------------- */

nmq_proto_status_t protocol_validate(const uint8_t *buf, size_t buf_len)
{
    if (!buf || buf_len < NMQ_HEADER_SIZE) {
        return NMQ_PROTO_ERR_SHORT;
    }

    /* Check magic */
    if (buf[0] != NMQ_MAGIC_0 || buf[1] != NMQ_MAGIC_1 || buf[2] != NMQ_MAGIC_2) {
        return NMQ_PROTO_ERR_MAGIC;
    }

    /* Check version */
    if (buf[3] != NMQ_PROTOCOL_VERSION) {
        return NMQ_PROTO_ERR_VERSION;
    }

    /* Check message type */
    uint8_t mt = buf[4];
    if (mt < NMQ_MSG_PUBLISH || mt > NMQ_MSG_PONG) {
        return NMQ_PROTO_ERR_MSGTYPE;
    }

    /* Check payload length */
    uint32_t plen;
    memcpy(&plen, buf + 6, 4);
    plen = ntohl(plen);
    if (plen > NMQ_MAX_PAYLOAD) {
        return NMQ_PROTO_ERR_TOO_LARGE;
    }

    return NMQ_PROTO_OK;
}

/* ---------------------------------------------------------------------------
 * Utilities
 * --------------------------------------------------------------------------- */

void nmq_frame_free(nmq_frame_t *frame)
{
    if (frame && frame->payload) {
        free(frame->payload);
        frame->payload     = NULL;
        frame->payload_cap = 0;
    }
}

const char *nmq_msg_type_str(nmq_msg_type_t type)
{
    switch (type) {
        case NMQ_MSG_PUBLISH:     return "PUBLISH";
        case NMQ_MSG_SUBSCRIBE:   return "SUBSCRIBE";
        case NMQ_MSG_UNSUBSCRIBE: return "UNSUBSCRIBE";
        case NMQ_MSG_ACK:         return "ACK";
        case NMQ_MSG_NACK:        return "NACK";
        case NMQ_MSG_HEARTBEAT:   return "HEARTBEAT";
        case NMQ_MSG_AUTH:        return "AUTH";
        case NMQ_MSG_ADMIN:       return "ADMIN";
        case NMQ_MSG_PING:        return "PING";
        case NMQ_MSG_PONG:        return "PONG";
        default:                  return "UNKNOWN";
    }
}
