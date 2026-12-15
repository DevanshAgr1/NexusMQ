/**
 * @file consumer.c
 * @brief Standalone Consumer Process for NexusMQ.
 *
 * Dequeues messages from the shared memory bounded ring buffer or socket,
 * demonstrating process synchronization, priority dispatch, and verification.
 */

#include "client.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <signal.h>

static volatile bool g_running = true;

static void sig_handler(int sig) {
    (void)sig;
    g_running = false;
}

static void print_usage(const char *prog) {
    printf("NexusMQ Consumer CLI\n");
    printf("Usage: %s [options]\n", prog);
    printf("  --mode <shm|tcp>          Connection mode (default: shm)\n");
    printf("  --host <ip>               Broker IP for TCP (default: 127.0.0.1)\n");
    printf("  --port <port>             Broker TCP port (default: 7654)\n");
    printf("  --count <N>               Max messages to consume (default: 0 = continuous)\n");
    printf("  --no-wait                 Exit immediately once available messages are drained\n");
}

int main(int argc, char *argv[]) {
    signal(SIGINT, sig_handler);
    signal(SIGTERM, sig_handler);

    const char *mode = "shm";
    const char *host = "127.0.0.1";
    uint16_t port = 7654;
    int max_count = 0;
    bool no_wait = false;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mode") == 0 && i + 1 < argc) mode = argv[++i];
        else if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) host = argv[++i];
        else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) port = (uint16_t)atoi(argv[++i]);
        else if (strcmp(argv[i], "--count") == 0 && i + 1 < argc) max_count = atoi(argv[++i]);
        else if (strcmp(argv[i], "--topic") == 0 && i + 1 < argc) { (void)argv[++i]; }
        else if (strcmp(argv[i], "--no-wait") == 0) no_wait = true;
        else if (strcmp(argv[i], "--help") == 0) {
            print_usage(argv[0]);
            return 0;
        }
    }

    printf("=========================================\n");
    printf("  NexusMQ Consumer (PID: %d)\n", (int)getpid());
    printf("  Awaiting messages via Mode=%s...\n", mode);
    printf("=========================================\n");

    nmq_client_t *cli = nmq_client_create();
    if (!cli) {
        fprintf(stderr, "Failed to create consumer client context.\n");
        return 1;
    }

    if (strcmp(mode, "shm") == 0) {
        if (nmq_connect_shm(cli, "/nexusmq_shm") != 0) {
            fprintf(stderr, "Error attaching to shared memory segment '/nexusmq_shm'. Is broker running?\n");
            nmq_client_destroy(cli);
            return 1;
        }
        printf("[CONNECTED] Attached to POSIX Shared Memory segment '/nexusmq_shm'\n");
    } else {
        if (nmq_connect_tcp(cli, host, port) != 0) {
            fprintf(stderr, "Error connecting via TCP to %s:%u\n", host, port);
            nmq_client_destroy(cli);
            return 1;
        }
        printf("[CONNECTED] Established TCP connection to %s:%u\n", host, port);
    }

    const char *prio_str[] = {"CRITICAL", "HIGH", "MEDIUM", "LOW"};
    int consumed = 0;

    while (g_running && (max_count == 0 || consumed < max_count)) {
        Message_t msg;
        int res = nmq_receive(cli, &msg, 1000);
        if (res == 0) {
            consumed++;
            const char *pstr = (msg.priority >= 0 && msg.priority <= 3) ? prio_str[msg.priority] : "UNKNOWN";
            printf("[RECV] #%-4d | ID: %-4lu | From PID: %-5d | Prio: %-8s | Topic: %-16s | Data: %s\n",
                   consumed, (unsigned long)msg.msg_id, (int)msg.sender_pid, pstr, msg.topic, msg.payload);
        } else {
            if (no_wait) break;
            usleep(50000); /* 50ms */
        }
    }

    printf("\nConsumer stopping. Total consumed: %d messages.\n", consumed);
    nmq_client_destroy(cli);
    return 0;
}
