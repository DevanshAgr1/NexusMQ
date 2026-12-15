/**
 * @file producer.c
 * @brief Standalone Producer Process for NexusMQ.
 *
 * Demonstrates high-throughput message publishing with priority levels,
 * payload validation, and performance timing.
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
    printf("NexusMQ Producer CLI\n");
    printf("Usage: %s [options]\n", prog);
    printf("  --mode <shm|tcp>          Connection mode (default: shm)\n");
    printf("  --host <ip>               Broker IP for TCP (default: 127.0.0.1)\n");
    printf("  --port <port>             Broker TCP port (default: 7654)\n");
    printf("  --topic <name>            Topic string (default: sys/events)\n");
    printf("  --priority <0|1|2|3>      0=CRITICAL, 1=HIGH, 2=MED, 3=LOW (default: 2)\n");
    printf("  --count <N>               Number of messages to produce (default: 10, 0=infinite)\n");
    printf("  --interval <ms>           Delay between messages in ms (default: 100)\n");
    printf("  --msg <text>              Custom payload text\n");
}

int main(int argc, char *argv[]) {
    signal(SIGINT, sig_handler);
    signal(SIGTERM, sig_handler);

    const char *mode = "shm";
    const char *host = "127.0.0.1";
    uint16_t port = 7654;
    const char *topic = "telemetry/sensors";
    int priority = MSG_PRIORITY_MEDIUM;
    int count = 10;
    int interval_ms = 100;
    const char *custom_msg = NULL;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--mode") == 0 && i + 1 < argc) mode = argv[++i];
        else if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) host = argv[++i];
        else if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) port = (uint16_t)atoi(argv[++i]);
        else if (strcmp(argv[i], "--topic") == 0 && i + 1 < argc) topic = argv[++i];
        else if (strcmp(argv[i], "--priority") == 0 && i + 1 < argc) priority = atoi(argv[++i]);
        else if (strcmp(argv[i], "--count") == 0 && i + 1 < argc) count = atoi(argv[++i]);
        else if (strcmp(argv[i], "--interval") == 0 && i + 1 < argc) interval_ms = atoi(argv[++i]);
        else if (strcmp(argv[i], "--msg") == 0 && i + 1 < argc) custom_msg = argv[++i];
        else if (strcmp(argv[i], "--help") == 0) {
            print_usage(argv[0]);
            return 0;
        }
    }

    printf("=========================================\n");
    printf("  NexusMQ Producer (PID: %d)\n", (int)getpid());
    printf("  Target: Mode=%s | Topic=%s | Priority=%d\n", mode, topic, priority);
    printf("=========================================\n");

    nmq_client_t *cli = nmq_client_create();
    if (!cli) {
        fprintf(stderr, "Failed to create client context.\n");
        return 1;
    }

    if (strcmp(mode, "shm") == 0) {
        if (nmq_connect_shm(cli, "/nexusmq_shm") != 0) {
            fprintf(stderr, "Error connecting to shared memory segment '/nexusmq_shm'. Is broker running?\n");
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

    int sent = 0;
    char payload_buf[512];

    const char *prio_str[] = {"CRITICAL", "HIGH", "MEDIUM", "LOW"};
    const char *cur_prio = (priority >= 0 && priority <= 3) ? prio_str[priority] : "CUSTOM";

    while (g_running && (count == 0 || sent < count)) {
        sent++;
        if (custom_msg) {
            snprintf(payload_buf, sizeof(payload_buf), "[Seq #%d] %s", sent, custom_msg);
        } else {
            snprintf(payload_buf, sizeof(payload_buf),
                     "Payload packet #%d from Producer PID %d (Timestamp: %ld)",
                     sent, (int)getpid(), time(NULL));
        }

        int res = nmq_publish(cli, topic, payload_buf, strlen(payload_buf) + 1,
                              (MessagePriority)priority, 60);

        if (res == 0) {
            printf("[PUB OK] #%-4d | Prio: %-8s | Topic: %-18s | Size: %lu B\n",
                   sent, cur_prio, topic, strlen(payload_buf) + 1);
        } else {
            printf("[PUB FAIL] Queue full or write error at msg #%d\n", sent);
        }

        if (interval_ms > 0 && (count == 0 || sent < count)) {
            usleep(interval_ms * 1000);
        }
    }

    printf("\nFinished producing. Total messages sent: %d\n", sent);
    nmq_client_destroy(cli);
    return 0;
}
