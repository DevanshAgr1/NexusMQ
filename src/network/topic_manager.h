/**
 * @file topic_manager.h
 * @brief Pub/Sub topic management with wildcard matching and consumer groups.
 *
 * Topics are structured as '/'-separated hierarchies (e.g. "sensor/room1/temp").
 * Two wildcard characters follow MQTT conventions:
 *
 *   '+' matches exactly one level     ("sensor/+/temp" matches "sensor/room1/temp")
 *   '#' matches zero or more levels   ("logs/#" matches "logs", "logs/app", "logs/app/error")
 *
 * The topic tree is a trie where each node is one path segment.
 *
 * Consumer Groups
 * ───────────────
 * When multiple subscribers belong to the same consumer group on a topic,
 * each message is delivered to exactly ONE member (round-robin).
 * Subscribers without a group get a full copy (fan-out).
 */

#pragma once

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <pthread.h>

#include "connection.h"

/* ---------------------------------------------------------------------------
 * Constants
 * --------------------------------------------------------------------------- */

#define TOPIC_MAX_LENGTH        256   /**< Max topic string length */
#define TOPIC_MAX_LEVELS         16   /**< Max '/' depth */
#define TOPIC_MAX_SUBSCRIBERS   1024  /**< Per-topic subscriber cap */
#define TOPIC_MAX_GROUPS         64   /**< Max consumer groups per topic */
#define CONSUMER_GROUP_NAME_MAX  64

/* ---------------------------------------------------------------------------
 * Subscriber entry
 * --------------------------------------------------------------------------- */

typedef struct {
    nmq_connection_t *conn;              /**< Subscriber connection */
    uint32_t          ref_count;         /**< Reference count */
    char              group[CONSUMER_GROUP_NAME_MAX]; /**< "" = no group (fan-out) */
} topic_subscriber_t;

/* ---------------------------------------------------------------------------
 * Consumer group (round-robin state)
 * --------------------------------------------------------------------------- */

typedef struct {
    char               name[CONSUMER_GROUP_NAME_MAX];
    topic_subscriber_t *members;         /**< Array of group members */
    int                 member_count;
    int                 member_cap;
    int                 rr_index;        /**< Round-robin pointer */
} consumer_group_t;

/* ---------------------------------------------------------------------------
 * Topic node — one level of the topic trie
 * --------------------------------------------------------------------------- */

typedef struct topic_node {
    char                segment[TOPIC_MAX_LENGTH]; /**< This level's name */

    /* ── Subscribers (fan-out, no group) ────────────────────────────── */
    topic_subscriber_t *subscribers;
    int                 subscriber_count;
    int                 subscriber_cap;

    /* ── Consumer groups ────────────────────────────────────────────── */
    consumer_group_t   *groups;
    int                 group_count;
    int                 group_cap;

    /* ── Trie children ──────────────────────────────────────────────── */
    struct topic_node **children;
    int                 child_count;
    int                 child_cap;

    /* ── Statistics ─────────────────────────────────────────────────── */
    uint64_t            msgs_routed;
} topic_node_t;

/* ---------------------------------------------------------------------------
 * Topic manager — owns the root of the trie
 * --------------------------------------------------------------------------- */

typedef struct {
    topic_node_t  *root;            /**< Root node (segment = "") */
    int            total_topics;    /**< Number of leaf topics */
    int            total_subscribers;
    pthread_rwlock_t lock;          /**< Readers can match concurrently */
} topic_manager_t;

/* ---------------------------------------------------------------------------
 * Match result — collected during wildcard walk
 * --------------------------------------------------------------------------- */

typedef struct {
    nmq_connection_t **targets;    /**< Connections to deliver to */
    int                count;
    int                capacity;
} topic_match_result_t;

/* ---------------------------------------------------------------------------
 * Public API
 * --------------------------------------------------------------------------- */

/**
 * Create and initialize a topic manager.
 *
 * @return Heap-allocated manager, or NULL on failure.
 */
topic_manager_t *topic_create(void);

/**
 * Subscribe a connection to a topic (with optional consumer group).
 *
 * @param tm      Topic manager.
 * @param topic   Topic string (e.g. "sensor/room1/temp").
 * @param conn    Subscriber connection.
 * @param group   Consumer group name, or "" / NULL for fan-out.
 * @return 0 on success, -1 on error.
 */
int topic_subscribe(topic_manager_t *tm,
                    const char *topic,
                    nmq_connection_t *conn,
                    const char *group);

/**
 * Unsubscribe a connection from a topic.
 *
 * @return 0 on success, -1 if not found.
 */
int topic_unsubscribe(topic_manager_t *tm,
                      const char *topic,
                      nmq_connection_t *conn);

/**
 * Unsubscribe a connection from ALL topics (call on disconnect).
 */
void topic_unsubscribe_all(topic_manager_t *tm, nmq_connection_t *conn);

/**
 * Match a published topic against all subscriptions (including wildcards)
 * and return the set of connections that should receive the message.
 *
 * The caller must free result->targets when done.
 *
 * @param tm      Topic manager.
 * @param topic   The concrete topic the message was published to.
 * @param result  Receives the matched connections.
 * @return 0 on success, -1 on error.
 */
int topic_match(topic_manager_t *tm,
                const char *topic,
                topic_match_result_t *result);

/**
 * Route a message to all matching subscribers.
 *
 * Internally calls topic_match(), then conn_send() on each target.
 *
 * @param tm      Topic manager.
 * @param topic   Topic string.
 * @param data    Encoded protocol frame to send.
 * @param len     Length of the frame.
 * @return Number of connections the message was sent to, or -1 on error.
 */
int topic_route_message(topic_manager_t *tm,
                        const char *topic,
                        const void *data,
                        size_t len);

/**
 * List all currently registered topics.
 *
 * @param tm          Topic manager.
 * @param[out] topics Receives array of topic strings (caller frees each + array).
 * @param[out] count  Number of topics returned.
 * @return 0 on success, -1 on error.
 */
int topic_list(topic_manager_t *tm, char ***topics, int *count);

/**
 * Destroy the topic manager and free all resources.
 */
void topic_destroy(topic_manager_t *tm);

/**
 * Free a match result's internal allocations.
 */
void topic_match_result_free(topic_match_result_t *result);
