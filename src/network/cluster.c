/**
 * @file cluster.c
 * @brief Experimental, not connected: scaffolded multi-node clustering and discovery.
 */

#include "cluster.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#else
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/in.h>
#endif

const char *cluster_role_str(cluster_role_t role) {
    switch (role) {
        case CLUSTER_ROLE_LEADER: return "LEADER";
        case CLUSTER_ROLE_CANDIDATE: return "CANDIDATE";
        case CLUSTER_ROLE_FOLLOWER: return "FOLLOWER";
        default: return "UNKNOWN";
    }
}

cluster_state_t *cluster_init(uint16_t tcp_port, uint16_t udp_port) {
    cluster_state_t *cs = (cluster_state_t *)calloc(1, sizeof(cluster_state_t));
    if (!cs) return NULL;

    snprintf(cs->node_id, sizeof(cs->node_id), "node-%d-%d", (int)getpid(), (int)(rand() % 1000));
    cs->role = CLUSTER_ROLE_FOLLOWER;
    cs->current_term = 0;
    cs->tcp_port = tcp_port;
    cs->udp_port = udp_port ? udp_port : CLUSTER_UDP_PORT;
    cs->udp_fd = -1;
    pthread_mutex_init(&cs->lock, NULL);

    return cs;
}

int cluster_join(cluster_state_t *cluster) {
    if (!cluster) return -1;
    pthread_mutex_lock(&cluster->lock);
    /* By default single node elects itself if no peers */
    cluster->role = CLUSTER_ROLE_LEADER;
    strncpy(cluster->leader_id, cluster->node_id, sizeof(cluster->leader_id) - 1);
    cluster->current_term = 1;
    pthread_mutex_unlock(&cluster->lock);
    return 0;
}

int cluster_elect_leader(cluster_state_t *cluster) {
    if (!cluster) return -1;
    pthread_mutex_lock(&cluster->lock);
    cluster->current_term++;
    cluster->role = CLUSTER_ROLE_LEADER;
    strncpy(cluster->leader_id, cluster->node_id, sizeof(cluster->leader_id) - 1);
    cluster->elections_won++;
    pthread_mutex_unlock(&cluster->lock);
    return 0;
}

int cluster_replicate(cluster_state_t *cluster, const void *data, size_t len) {
    (void)data;
    (void)len;
    if (!cluster) return -1;
    return 0;
}

int cluster_heartbeat(cluster_state_t *cluster) {
    if (!cluster) return -1;
    return 0;
}

void cluster_get_status(const cluster_state_t *cluster, cluster_status_t *out) {
    if (!cluster || !out) return;
    strncpy(out->node_id, cluster->node_id, sizeof(out->node_id) - 1);
    out->role = cluster->role;
    out->term = cluster->current_term;
    strncpy(out->leader_id, cluster->leader_id, sizeof(out->leader_id) - 1);
    out->peer_count = cluster->peer_count;
    out->alive_peers = 0;
    out->quorum = true;
}

void cluster_shutdown(cluster_state_t *cluster) {
    if (!cluster) return;
    cluster->running = false;
    if (cluster->udp_fd >= 0) {
        close(cluster->udp_fd);
        cluster->udp_fd = -1;
    }
}

void cluster_destroy(cluster_state_t *cluster) {
    if (!cluster) return;
    cluster_shutdown(cluster);
    pthread_mutex_destroy(&cluster->lock);
    free(cluster);
}
