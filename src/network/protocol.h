/**
 * @file protocol.h
 * @brief NMQ Protocol v1 — Custom binary wire protocol for NexusMQ.
 *
 * The NMQ protocol is a compact binary protocol designed for high-throughput,
 * low-latency message passing between NexusMQ brokers and clients.
 *
 * Wire format (22-byte header):
 * ┌───────┬─────────┬──────────┬───────┬─────────────┬────────┬──────────┐
 * │ magic │ version │ msg_type │ flags │ payload_len │ msg_id │ checksum │
 * │  3B   │   1B    │    1B    │  1B   │     4B      │   8B   │    4B    │
 * └───────┴─────────┴──────────┴───────┴─────────────┴────────┴──────────┘
 *
 * Magic bytes: 0x4E 0x4D 0x51 ('N' 'M' 'Q')
 * Checksum: CRC32 over (header without checksum field + payload)
 */

#pragma once

#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>
#include <string.h>

/* ---------------------------------------------------------------------------
 * Protocol constants
 * --------------------------------------------------------------------------- */

/** Magic bytes identifying an NMQ frame on the wire. */
#define NMQ_MAGIC_0        0x4E  /* 'N' */
#define NMQ_MAGIC_1        0x4D  /* 'M' */
#define NMQ_MAGIC_2        0x51  /* 'Q' */

/** Current protocol version. */
#define NMQ_PROTOCOL_VERSION  1

/** Fixed header size in bytes. */
#define NMQ_HEADER_SIZE    22

/** Maximum payload size (4 MB). */
#define NMQ_MAX_PAYLOAD    (4 * 1024 * 1024)

/* ---------------------------------------------------------------------------
 * Message types (1 byte)
 * --------------------------------------------------------------------------- */

typedef enum {
    NMQ_MSG_PUBLISH      = 0x01,  /**< Publish a message to a topic */
    NMQ_MSG_SUBSCRIBE    = 0x02,  /**< Subscribe to a topic pattern */
    NMQ_MSG_UNSUBSCRIBE  = 0x03,  /**< Unsubscribe from a topic */
    NMQ_MSG_ACK          = 0x04,  /**< Positive acknowledgement */
    NMQ_MSG_NACK         = 0x05,  /**< Negative acknowledgement */
    NMQ_MSG_HEARTBEAT    = 0x06,  /**< Keep-alive heartbeat */
    NMQ_MSG_AUTH         = 0x07,  /**< Authentication handshake */
    NMQ_MSG_ADMIN        = 0x08,  /**< Administrative command */
    NMQ_MSG_PING         = 0x09,  /**< Latency probe request */
    NMQ_MSG_PONG         = 0x0A   /**< Latency probe response */
} nmq_msg_type_t;

/* ---------------------------------------------------------------------------
 * Flags (1 byte, bitmask)
 * --------------------------------------------------------------------------- */

#define NMQ_FLAG_PRIORITY_HIGH     0x01  /**< High priority delivery */
#define NMQ_FLAG_PRIORITY_CRITICAL 0x02  /**< Critical — preempts queue */
#define NMQ_FLAG_PERSISTENT        0x04  /**< Persist to WAL before ACK */
#define NMQ_FLAG_COMPRESSED        0x08  /**< Payload is zlib-compressed */
#define NMQ_FLAG_ENCRYPTED         0x10  /**< Payload is AES-encrypted */
#define NMQ_FLAG_HAS_TOPIC         0x20  /**< Payload prefixed with NUL-terminated topic */

/* ---------------------------------------------------------------------------
 * Protocol header (packed, 22 bytes)
 * --------------------------------------------------------------------------- */

/**
 * On-wire header.  Packed to exactly 22 bytes so it can be cast directly from
 * a read buffer for zero-copy parsing on little-endian hosts (with appropriate
 * byte-order conversion on big-endian).
 */
typedef struct __attribute__((packed)) {
    uint8_t  magic[3];        /**< Must be { 0x4E, 0x4D, 0x51 } */
    uint8_t  version;         /**< Protocol version (currently 1) */
    uint8_t  msg_type;        /**< One of nmq_msg_type_t */
    uint8_t  flags;           /**< Bitmask of NMQ_FLAG_* */
    uint32_t payload_len;     /**< Payload size in bytes (network order) */
    uint64_t msg_id;          /**< Unique message ID (network order) */
    uint32_t checksum;        /**< CRC32 of header[0..17] + payload */
} nmq_header_t;

_Static_assert(sizeof(nmq_header_t) == NMQ_HEADER_SIZE,
               "nmq_header_t must be exactly 22 bytes");

/* ---------------------------------------------------------------------------
 * Complete protocol frame (header + payload)
 * --------------------------------------------------------------------------- */

typedef struct {
    nmq_header_t header;
    uint8_t     *payload;     /**< Heap-allocated payload (may be NULL) */
    size_t       payload_cap; /**< Allocated capacity of payload buffer */
} nmq_frame_t;

/* ---------------------------------------------------------------------------
 * Return codes
 * --------------------------------------------------------------------------- */

typedef enum {
    NMQ_PROTO_OK            =  0,
    NMQ_PROTO_ERR_MAGIC     = -1,  /**< Bad magic bytes */
    NMQ_PROTO_ERR_VERSION   = -2,  /**< Unsupported version */
    NMQ_PROTO_ERR_CHECKSUM  = -3,  /**< CRC mismatch */
    NMQ_PROTO_ERR_TOO_LARGE = -4,  /**< Payload exceeds NMQ_MAX_PAYLOAD */
    NMQ_PROTO_ERR_SHORT     = -5,  /**< Not enough bytes for a full header */
    NMQ_PROTO_ERR_NOMEM     = -6,  /**< malloc failed */
    NMQ_PROTO_ERR_MSGTYPE   = -7   /**< Unknown message type */
} nmq_proto_status_t;

/* ---------------------------------------------------------------------------
 * Public API
 * --------------------------------------------------------------------------- */

/**
 * Create and populate a protocol header.
 *
 * @param[out] hdr         Destination header struct.
 * @param      msg_type    One of nmq_msg_type_t.
 * @param      flags       Bitmask of NMQ_FLAG_*.
 * @param      payload_len Length of the payload that follows the header.
 * @param      msg_id      Unique message identifier.
 */
void protocol_create_header(nmq_header_t *hdr,
                            nmq_msg_type_t msg_type,
                            uint8_t flags,
                            uint32_t payload_len,
                            uint64_t msg_id);

/**
 * Encode (serialize) a frame into a contiguous wire buffer.
 *
 * The caller must free() the returned buffer.
 *
 * @param      frame       Frame to encode.
 * @param[out] out_buf     Receives pointer to the allocated wire buffer.
 * @param[out] out_len     Receives total byte length of the wire buffer.
 * @return NMQ_PROTO_OK on success, negative error code on failure.
 */
nmq_proto_status_t protocol_encode(const nmq_frame_t *frame,
                                   uint8_t **out_buf,
                                   size_t *out_len);

/**
 * Decode (deserialize) a wire buffer into a frame.
 *
 * On success the frame's payload is heap-allocated; caller must free it
 * (or call nmq_frame_free()).
 *
 * @param      buf      Input wire buffer (at least NMQ_HEADER_SIZE bytes).
 * @param      buf_len  Length of the input buffer.
 * @param[out] frame    Destination frame.
 * @return NMQ_PROTO_OK on success, negative error code on failure.
 */
nmq_proto_status_t protocol_decode(const uint8_t *buf,
                                   size_t buf_len,
                                   nmq_frame_t *frame);

/**
 * Validate just the header portion of a buffer without full decode.
 *
 * Useful for quick rejection of garbage data.
 *
 * @param buf     Buffer containing at least NMQ_HEADER_SIZE bytes.
 * @param buf_len Length of the buffer.
 * @return NMQ_PROTO_OK if the header looks valid, negative error otherwise.
 */
nmq_proto_status_t protocol_validate(const uint8_t *buf, size_t buf_len);

/**
 * Compute CRC32 for a data block (used internally for checksum calculation).
 *
 * @param data  Pointer to data.
 * @param len   Length of data.
 * @return CRC32 checksum.
 */
uint32_t protocol_crc32(const uint8_t *data, size_t len);

/**
 * Free a frame's payload (sets payload to NULL).
 */
void nmq_frame_free(nmq_frame_t *frame);

/**
 * Return a human-readable string for a message type.
 */
const char *nmq_msg_type_str(nmq_msg_type_t type);

/**
 * Fast header serializer.
 */
static inline void protocol_encode_header(const nmq_header_t *hdr, uint8_t *out_buf) {
    if (hdr && out_buf) {
        memcpy(out_buf, hdr, NMQ_HEADER_SIZE);
    }
}

/**
 * Fast header deserializer with magic validation.
 */
static inline int protocol_decode_header(const uint8_t *in_buf, nmq_header_t *out_hdr) {
    if (!in_buf || !out_hdr) return -1;
    if (in_buf[0] != NMQ_MAGIC_0 || in_buf[1] != NMQ_MAGIC_1 || in_buf[2] != NMQ_MAGIC_2) {
        return -1;
    }
    memcpy(out_hdr, in_buf, NMQ_HEADER_SIZE);
    return 0;
}
