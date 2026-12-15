/**
 * @file test_ring_buffer.c
 * @brief Unit tests for NexusMQ ring buffer and synchronization primitives.
 */

#include "nexusmq.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>

int main(void) {
    printf("==================================================\n");
    printf("  RUNNING UNIT TESTS: Ring Buffer & Priority Queue\n");
    printf("==================================================\n\n");

    static RingBuffer rb;
    memset(&rb, 0, sizeof(rb));
    NmqStatus st = ring_buffer_init(&rb);
    assert(st == NMQ_OK);
    assert(ring_buffer_is_empty(&rb));
    printf("[TEST 1] ring_buffer_init() passed.\n");

    /* Enqueue normal priority */
    Message_t msg1;
    memset(&msg1, 0, sizeof(msg1));
    msg1.msg_id = 101;
    msg1.priority = MSG_PRIORITY_LOW;
    strcpy(msg1.payload, "Low priority task");
    msg1.payload_len = strlen(msg1.payload) + 1;
    st = ring_buffer_enqueue(&rb, &msg1);
    assert(st == NMQ_OK);
    assert(!ring_buffer_is_empty(&rb));
    printf("[TEST 2] Enqueue LOW priority message passed.\n");

    /* Enqueue CRITICAL priority (must preempt to front of queue) */
    Message_t msg2;
    memset(&msg2, 0, sizeof(msg2));
    msg2.msg_id = 102;
    msg2.priority = MSG_PRIORITY_CRITICAL;
    strcpy(msg2.payload, "CRITICAL EMERGENCY ALARM");
    msg2.payload_len = strlen(msg2.payload) + 1;
    st = ring_buffer_enqueue(&rb, &msg2);
    assert(st == NMQ_OK);
    printf("[TEST 3] Enqueue CRITICAL priority message passed.\n");

    /* Dequeue should return the CRITICAL message first! */
    Message_t out1;
    st = ring_buffer_dequeue(&rb, &out1);
    assert(st == NMQ_OK);
    printf("  -> Dequeued message ID: %lu (Priority: %d, Payload: '%s')\n",
           (unsigned long)out1.msg_id, out1.priority, out1.payload);
    assert(out1.priority == MSG_PRIORITY_CRITICAL);
    printf("[TEST 4] Priority preemption verified: CRITICAL dequeued before LOW.\n");

    /* Next dequeue should return msg1 */
    Message_t out2;
    st = ring_buffer_dequeue(&rb, &out2);
    assert(st == NMQ_OK);
    assert(out2.msg_id == 101);
    printf("[TEST 5] FIFO order for normal messages verified.\n");

    assert(ring_buffer_is_empty(&rb));
    printf("[TEST 6] Empty queue check verified.\n");

    /* Verify FIFO ordering among multiple CRITICAL messages even with LOW queued */
    Message_t low_bg;
    memset(&low_bg, 0, sizeof(low_bg));
    low_bg.msg_id = 999;
    low_bg.priority = MSG_PRIORITY_LOW;
    strcpy(low_bg.payload, "Background low");
    low_bg.payload_len = (uint32_t)strlen(low_bg.payload) + 1;
    assert(ring_buffer_enqueue(&rb, &low_bg) == NMQ_OK);

    for (uint64_t id = 1; id <= 8; id++) {
        Message_t crit;
        memset(&crit, 0, sizeof(crit));
        crit.msg_id = id;
        crit.priority = MSG_PRIORITY_CRITICAL;
        snprintf(crit.payload, sizeof(crit.payload), "Crit #%lu", (unsigned long)id);
        crit.payload_len = (uint32_t)strlen(crit.payload) + 1;
        assert(ring_buffer_enqueue(&rb, &crit) == NMQ_OK);
    }

    for (uint64_t expected_id = 1; expected_id <= 8; expected_id++) {
        Message_t out;
        assert(ring_buffer_dequeue(&rb, &out) == NMQ_OK);
        assert(out.priority == MSG_PRIORITY_CRITICAL);
        assert(out.msg_id == expected_id);
    }
    Message_t out_low;
    assert(ring_buffer_dequeue(&rb, &out_low) == NMQ_OK);
    assert(out_low.msg_id == 999);
    assert(ring_buffer_is_empty(&rb));
    printf("[TEST 7] CRITICAL FIFO ordering (1..8 before LOW 999) verified.\n");

    printf("\nAll 7 Ring Buffer unit tests PASSED successfully!\n");
    return 0;
}
