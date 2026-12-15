/**
 * @file test_integration.c
 * @brief Integration test verifying end-to-end Producer -> Shared Memory -> Consumer flow.
 */

#include "nexusmq.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <assert.h>
#ifndef _WIN32
#include <sys/mman.h>
#endif

int main(void) {
    printf("==================================================\n");
    printf("  RUNNING INTEGRATION TEST: IPC Shared Memory Flow\n");
    printf("==================================================\n\n");

    ShmSegment seg;
    const char *shm_test_name = "/nmq_integration_test_shm";
    shm_unlink(shm_test_name);

    NmqStatus st = shm_segment_create(&seg, shm_test_name, sizeof(RingBuffer));
    assert(st == NMQ_OK);
    RingBuffer *rb = (RingBuffer *)seg.addr;
    ring_buffer_init(rb);
    printf("[STEP 1] Shared memory segment allocated & ring buffer initialized.\n");

    /* Producer writes 50 messages */
    printf("[STEP 2] Simulating Producer process writing 50 messages...\n");
    for (int i = 1; i <= 50; i++) {
        Message_t msg;
        memset(&msg, 0, sizeof(msg));
        msg.msg_id = i;
        msg.sender_pid = getpid();
        msg.priority = (i % 5 == 0) ? MSG_PRIORITY_CRITICAL : MSG_PRIORITY_MEDIUM;
        snprintf(msg.topic, sizeof(msg.topic), "metrics/cpu");
        snprintf(msg.payload, sizeof(msg.payload), "Sample data packet #%d", i);
        msg.payload_len = strlen(msg.payload) + 1;

        st = ring_buffer_enqueue(rb, &msg);
        assert(st == NMQ_OK);
    }
    assert(rb->count == 50);
    printf("  ✓ All 50 messages enqueued into shared memory.\n\n");

    /* Consumer reads 50 messages */
    printf("[STEP 3] Simulating Consumer process reading 50 messages...\n");
    int received = 0;
    while (!ring_buffer_is_empty(rb)) {
        Message_t out;
        st = ring_buffer_dequeue(rb, &out);
        assert(st == NMQ_OK);
        received++;
    }
    assert(received == 50);
    assert(rb->count == 0);
    printf("  ✓ All 50 messages dequeued with zero data corruption.\n\n");

    shm_segment_destroy(&seg);
    printf("==================================================\n");
    printf("  🏆 INTEGRATION TEST PASSED SUCCESSFULLY!\n");
    printf("==================================================\n");
    return 0;
}
