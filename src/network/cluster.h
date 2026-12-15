/**
 * @file cluster.h
 * @brief Multi-node clustering for NexusMQ.
 *
 * Clustering enables horizontal scaling by forming a group of NexusMQ nodes:
 *
 *   • Discovery: nodes find each other via UDP broadcast on port 7655.
 *   • Leader election: Bully algorithm — highest node_id wins.
 *   • Replication: the leader replicates messages to followers.
 *   • Split-brain: detected via quorum checks; minority partitions demote to
 *     read-only until they rejoin the majority.
 *
 * Cluster state is kept in-memory; persistent state relies on the WAL layer.
 */

#pragma once

#include <stdint.h>
#include <stdbool.h>
#include <time.h>
#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#else
#include <netinet/in.h>
#endif
#include <pthread.h>

/* ---------------------------------------------------------------------------
 * Constants
 * --------------------------------------------------------------------------- */

#define CLUSTER_UDP_PORT           7655
#define CLUSTER_MAX_PEERS          32
#define CLUSTER_HEARTBEAT_INTERVAL_S  2
#define CLUSTER_ELECTION_TIMEOUT_S    5
#define CLUSTER_NODE_ID_LEN        64

/* ---------------------------------------------------------------------------
 * Node roles
 * --------------------------------------------------------------------------- */

typedef enum {
    CLUSTER_ROLE_FOLLOWER  = 0,
    CLUSTER_ROLE_CANDIDATE = 1,
    CLUSTER_ROLE_LEADER    = 2
} cluster_role_t;

/* ---------------------------------------------------------------------------
 * Peer info
 * --------------------------------------------------------------------------- */

typedef struct {
    char               node_id[CLUSTER_NODE_ID_LEN];
    struct sockaddr_in addr;           /**< IP + cluster port */
    cluster_role_t     role;
    uint64_t           term;           /**< Election term */
    struct timespec    last_heartbeat; /**< When we last heard from this peer */
    bool               alive;
} cluster_peer_t;

/* ---------------------------------------------------------------------------
 * Cluster discovery message (UDP)
 * --------------------------------------------------------------------------- */

typedef enum {
    CLUSTER_MSG_DISCOVER     = 0x01,  /**< "Who's there?" broadcast */
    CLUSTER_MSG_ANNOUNCE     = 0x02,  /**< "I'm here" response */
    CLUSTER_MSG_ELECTION     = 0x03,  /**< Election request */
    CLUSTER_MSG_VICTORY      = 0x04,  /**< Leader claim */
    CLUSTER_MSG_HEARTBEAT    = 0x05,  /**< Leader heartbeat */
    CLUSTER_MSG_REPLICATE    = 0x06   /**< Message replication */
} cluster_msg_type_t;

typedef struct __attribute__((packed)) {
    uint8_t            magic[3];      /**< 'N','M','C' */
    uint8_t            msg_type;      /**< cluster_msg_type_t */
    char               node_id[CLUSTER_NODE_ID_LEN];
    uint64_t           term;
    uint16_t           tcp_port;      /**< This node's client TCP port */
    uint32_t           payload_len;
} cluster_msg_t;

/* ---------------------------------------------------------------------------
 * Cluster state
 * --------------------------------------------------------------------------- */

typedef struct {
    /* ── Identity ───────────────────────────────────────────────────── */
    char               node_id[CLUSTER_NODE_ID_LEN];
    cluster_role_t     role;
    uint64_t           current_term;

    /* ── Peer table ─────────────────────────────────────────────────── */
    cluster_peer_t     peers[CLUSTER_MAX_PEERS];
    int                peer_count;

    /* ── Networking ─────────────────────────────────────────────────── */
    int                udp_fd;         /**< UDP socket for discovery/election */
    uint16_t           udp_port;
    uint16_t           tcp_port;       /**< Our client-facing TCP port */

    /* ── Election state ─────────────────────────────────────────────── */
    bool               election_in_progress;
    struct timespec    election_start;

    /* ── Leader info ────────────────────────────────────────────────── */
    char               leader_id[CLUSTER_NODE_ID_LEN];

    /* ── Thread control ─────────────────────────────────────────────── */
    pthread_t          heartbeat_thread;
    pthread_t          listener_thread;
    volatile bool      running;
    pthread_mutex_t    lock;

    /* ── Statistics ─────────────────────────────────────────────────── */
    uint64_t           elections_started;
    uint64_t           elections_won;
    uint64_t           msgs_replicated;
    uint64_t           split_brains_detected;
} cluster_state_t;

/* ---------------------------------------------------------------------------
 * Cluster status snapshot (for admin/monitoring)
 * --------------------------------------------------------------------------- */

typedef struct {
    char            node_id[CLUSTER_NODE_ID_LEN];
    cluster_role_t  role;
    uint64_t        term;
    char            leader_id[CLUSTER_NODE_ID_LEN];
    int             peer_count;
    int             alive_peers;
    bool            quorum;
} cluster_status_t;

/* ---------------------------------------------------------------------------
 * Public API
 * --------------------------------------------------------------------------- */

/**
 * Initialize the cluster subsystem.
 *
 * Generates a node ID, opens the UDP discovery socket, and prepares internal
 * state.  Does not start any threads — call cluster_join() next.
 *
 * @param tcp_port  The TCP port this node listens on for clients.
 * @param udp_port  The UDP port for cluster comms (default CLUSTER_UDP_PORT).
 * @return Heap-allocated cluster state, or NULL on failure.
 */
cluster_state_t *cluster_init(uint16_t tcp_port, uint16_t udp_port);

/**
 * Join the cluster: broadcast DISCOVER, start heartbeat + listener threads.
 *
 * Returns immediately; discovery and election happen asynchronously.
 *
 * @return 0 on success, -1 on failure.
 */
int cluster_join(cluster_state_t *cluster);

/**
 * Trigger a leader election (Bully algorithm).
 *
 * Called automatically when the leader's heartbeat times out.
 * Can also be triggered manually for testing.
 *
 * @return 0 if election started, -1 on error.
 */
int cluster_elect_leader(cluster_state_t *cluster);

/**
 * Replicate a message to all follower nodes (leader only).
 *
 * @param data  Encoded message data.
 * @param len   Length of data.
 * @return Number of followers the message was sent to, or -1 on error.
 */
int cluster_replicate(cluster_state_t *cluster, const void *data, size_t len);

/**
 * Send a heartbeat to all peers (leader) or check leader liveness (follower).
 *
 * @return 0 on success, -1 on error.
 */
int cluster_heartbeat(cluster_state_t *cluster);

/**
 * Get a snapshot of the cluster status.
 */
void cluster_get_status(const cluster_state_t *cluster, cluster_status_t *out);

/**
 * Shut down cluster threads and close the UDP socket.
 */
void cluster_shutdown(cluster_state_t *cluster);

/**
 * Free all cluster resources.  Must be shut down first.
 */
void cluster_destroy(cluster_state_t *cluster);

/**
 * Return human-readable string for a cluster role.
 */
const char *cluster_role_str(cluster_role_t role);
