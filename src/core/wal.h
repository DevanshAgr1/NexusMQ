/**
 * @file wal.h
 * @brief Write-Ahead Log for crash recovery in NexusMQ.
 *
 * Provides durable, ordered logging of all enqueue / dequeue operations
 * so the message queue can be rebuilt after an unclean shutdown.
 *
 * On-disk format per record:
 *   [ WAL_RecordHeader ][ data (data_len bytes) ][ uint32_t crc32 ]
 *
 * Features:
 *   - Segment-based files; a new segment is opened when the current one
 *     exceeds NEXUSMQ_WAL_SEGMENT_SIZE (default 64 MiB).
 *   - Each write is fsync()'d for durability.
 *   - Checkpoints record a consistent snapshot; recovery replays only
 *     records written after the most recent checkpoint.
 *   - Compaction removes fully-consumed records to reclaim disk space.
 *
 * All type definitions and function declarations are in include/nexusmq.h.
 */
#pragma once

#include "nexusmq.h"
