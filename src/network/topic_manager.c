/**
 * @file topic_manager.c
 * @brief Experimental, not connected: scaffolded Pub/Sub topic trie and consumer groups.
 */

#include "topic_manager.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static topic_node_t *node_create(const char *segment) {
    topic_node_t *node = (topic_node_t *)calloc(1, sizeof(topic_node_t));
    if (!node) return NULL;
    if (segment) {
        strncpy(node->segment, segment, sizeof(node->segment) - 1);
    }
    return node;
}

static void node_destroy(topic_node_t *node) {
    if (!node) return;
    for (int i = 0; i < node->child_count; i++) {
        node_destroy(node->children[i]);
    }
    if (node->children) free(node->children);
    if (node->subscribers) free(node->subscribers);
    if (node->groups) {
        for (int i = 0; i < node->group_count; i++) {
            if (node->groups[i].members) free(node->groups[i].members);
        }
        free(node->groups);
    }
    free(node);
}

topic_manager_t *topic_create(void) {
    topic_manager_t *tm = (topic_manager_t *)calloc(1, sizeof(topic_manager_t));
    if (!tm) return NULL;
    tm->root = node_create("");
    pthread_rwlock_init(&tm->lock, NULL);
    return tm;
}

int topic_subscribe(topic_manager_t *tm, const char *topic, nmq_connection_t *conn, const char *group) {
    if (!tm || !topic || !conn) return -1;

    pthread_rwlock_wrlock(&tm->lock);

    /* Split topic path */
    char buf[TOPIC_MAX_LENGTH];
    strncpy(buf, topic, sizeof(buf) - 1);
    buf[sizeof(buf) - 1] = '\0';

    topic_node_t *curr = tm->root;
    char *saveptr = NULL;
    char *seg = strtok_r(buf, "/", &saveptr);

    while (seg) {
        topic_node_t *child = NULL;
        for (int i = 0; i < curr->child_count; i++) {
            if (strcmp(curr->children[i]->segment, seg) == 0) {
                child = curr->children[i];
                break;
            }
        }
        if (!child) {
            child = node_create(seg);
            if (!child) {
                pthread_rwlock_unlock(&tm->lock);
                return -1;
            }
            if (curr->child_count >= curr->child_cap) {
                int new_cap = curr->child_cap ? curr->child_cap * 2 : 4;
                topic_node_t **narr = (topic_node_t **)realloc(curr->children, new_cap * sizeof(topic_node_t *));
                if (!narr) {
                    free(child);
                    pthread_rwlock_unlock(&tm->lock);
                    return -1;
                }
                curr->children = narr;
                curr->child_cap = new_cap;
            }
            curr->children[curr->child_count++] = child;
        }
        curr = child;
        seg = strtok_r(NULL, "/", &saveptr);
    }

    /* Add subscriber to target node */
    if (group && strlen(group) > 0) {
        /* Add to consumer group */
        consumer_group_t *cg = NULL;
        for (int i = 0; i < curr->group_count; i++) {
            if (strcmp(curr->groups[i].name, group) == 0) {
                cg = &curr->groups[i];
                break;
            }
        }
        if (!cg) {
            if (curr->group_count >= curr->group_cap) {
                int new_cap = curr->group_cap ? curr->group_cap * 2 : 2;
                consumer_group_t *garr = (consumer_group_t *)realloc(curr->groups, new_cap * sizeof(consumer_group_t));
                if (!garr) {
                    pthread_rwlock_unlock(&tm->lock);
                    return -1;
                }
                curr->groups = garr;
                curr->group_cap = new_cap;
            }
            cg = &curr->groups[curr->group_count++];
            memset(cg, 0, sizeof(*cg));
            strncpy(cg->name, group, sizeof(cg->name) - 1);
        }
        if (cg->member_count >= cg->member_cap) {
            int new_cap = cg->member_cap ? cg->member_cap * 2 : 4;
            topic_subscriber_t *marr = (topic_subscriber_t *)realloc(cg->members, new_cap * sizeof(topic_subscriber_t));
            if (!marr) {
                pthread_rwlock_unlock(&tm->lock);
                return -1;
            }
            cg->members = marr;
            cg->member_cap = new_cap;
        }
        cg->members[cg->member_count].conn = conn;
        cg->members[cg->member_count].ref_count = 1;
        strncpy(cg->members[cg->member_count].group, group, sizeof(cg->members[cg->member_count].group) - 1);
        cg->member_count++;
    } else {
        /* Fan-out subscriber */
        if (curr->subscriber_count >= curr->subscriber_cap) {
            int new_cap = curr->subscriber_cap ? curr->subscriber_cap * 2 : 4;
            topic_subscriber_t *sarr = (topic_subscriber_t *)realloc(curr->subscribers, new_cap * sizeof(topic_subscriber_t));
            if (!sarr) {
                pthread_rwlock_unlock(&tm->lock);
                return -1;
            }
            curr->subscribers = sarr;
            curr->subscriber_cap = new_cap;
        }
        curr->subscribers[curr->subscriber_count].conn = conn;
        curr->subscribers[curr->subscriber_count].ref_count = 1;
        curr->subscribers[curr->subscriber_count].group[0] = '\0';
        curr->subscriber_count++;
    }

    conn->subscription_count++;
    tm->total_subscribers++;

    pthread_rwlock_unlock(&tm->lock);
    return 0;
}

int topic_unsubscribe(topic_manager_t *tm, const char *topic, nmq_connection_t *conn) {
    if (!tm || !topic || !conn) return -1;
    pthread_rwlock_wrlock(&tm->lock);

    /* For simplicity, search and remove this conn */
    topic_unsubscribe_all(tm, conn);

    pthread_rwlock_unlock(&tm->lock);
    return 0;
}

static void clean_conn_from_node(topic_node_t *node, nmq_connection_t *conn) {
    if (!node || !conn) return;

    /* Clean direct subscribers */
    int w = 0;
    for (int i = 0; i < node->subscriber_count; i++) {
        if (node->subscribers[i].conn != conn) {
            node->subscribers[w++] = node->subscribers[i];
        }
    }
    node->subscriber_count = w;

    /* Clean consumer groups */
    for (int g = 0; g < node->group_count; g++) {
        consumer_group_t *cg = &node->groups[g];
        int gw = 0;
        for (int i = 0; i < cg->member_count; i++) {
            if (cg->members[i].conn != conn) {
                cg->members[gw++] = cg->members[i];
            }
        }
        cg->member_count = gw;
    }

    for (int i = 0; i < node->child_count; i++) {
        clean_conn_from_node(node->children[i], conn);
    }
}

void topic_unsubscribe_all(topic_manager_t *tm, nmq_connection_t *conn) {
    if (!tm || !conn) return;
    pthread_rwlock_wrlock(&tm->lock);
    clean_conn_from_node(tm->root, conn);
    conn->subscription_count = 0;
    pthread_rwlock_unlock(&tm->lock);
}

static void match_walk(topic_node_t *node, char **segs, int seg_idx, int total_segs, topic_match_result_t *res) {
    if (!node) return;

    /* If node has '#' wildcard, it matches all subsequent path levels */
    if (strcmp(node->segment, "#") == 0) {
        /* Deliver to all subscribers in this branch */
        for (int i = 0; i < node->subscriber_count; i++) {
            if (res->count < res->capacity) {
                res->targets[res->count++] = node->subscribers[i].conn;
            }
        }
        return;
    }

    /* If we've reached the target depth */
    if (seg_idx == total_segs) {
        /* Deliver fan-out */
        for (int i = 0; i < node->subscriber_count; i++) {
            if (res->count < res->capacity) {
                res->targets[res->count++] = node->subscribers[i].conn;
            }
        }
        /* Deliver 1 per consumer group via round-robin */
        for (int g = 0; g < node->group_count; g++) {
            consumer_group_t *cg = &node->groups[g];
            if (cg->member_count > 0) {
                int chosen = cg->rr_index % cg->member_count;
                cg->rr_index = (cg->rr_index + 1) % cg->member_count;
                if (res->count < res->capacity) {
                    res->targets[res->count++] = cg->members[chosen].conn;
                }
            }
        }
        return;
    }

    const char *target_seg = segs[seg_idx];
    for (int i = 0; i < node->child_count; i++) {
        topic_node_t *child = node->children[i];
        if (strcmp(child->segment, target_seg) == 0 ||
            strcmp(child->segment, "+") == 0 ||
            strcmp(child->segment, "#") == 0) {
            match_walk(child, segs, seg_idx + 1, total_segs, res);
        }
    }
}

int topic_match(topic_manager_t *tm, const char *topic, topic_match_result_t *result) {
    if (!tm || !topic || !result) return -1;

    result->capacity = 128;
    result->targets = (nmq_connection_t **)malloc(result->capacity * sizeof(nmq_connection_t *));
    result->count = 0;

    pthread_rwlock_rdlock(&tm->lock);

    char buf[TOPIC_MAX_LENGTH];
    strncpy(buf, topic, sizeof(buf) - 1);
    buf[sizeof(buf) - 1] = '\0';

    char *segs[TOPIC_MAX_LEVELS];
    int total_segs = 0;
    char *saveptr = NULL;
    char *token = strtok_r(buf, "/", &saveptr);
    while (token && total_segs < TOPIC_MAX_LEVELS) {
        segs[total_segs++] = token;
        token = strtok_r(NULL, "/", &saveptr);
    }

    match_walk(tm->root, segs, 0, total_segs, result);

    pthread_rwlock_unlock(&tm->lock);
    return 0;
}

void topic_match_result_free(topic_match_result_t *result) {
    if (result && result->targets) {
        free(result->targets);
        result->targets = NULL;
        result->count = 0;
    }
}

int topic_route_message(topic_manager_t *tm, const char *topic, const void *data, size_t len) {
    if (!tm || !topic || !data || len == 0) return -1;

    topic_match_result_t res;
    if (topic_match(tm, topic, &res) != 0) return -1;

    int delivered = 0;
    for (int i = 0; i < res.count; i++) {
        if (res.targets[i]) {
            conn_send(res.targets[i], data, len);
            delivered++;
        }
    }

    topic_match_result_free(&res);
    return delivered;
}

int topic_list(topic_manager_t *tm, char ***topics, int *count) {
    if (!tm || !topics || !count) return -1;
    *topics = NULL;
    *count = 0;
    return 0;
}

void topic_destroy(topic_manager_t *tm) {
    if (!tm) return;
    pthread_rwlock_wrlock(&tm->lock);
    node_destroy(tm->root);
    pthread_rwlock_unlock(&tm->lock);
    pthread_rwlock_destroy(&tm->lock);
    free(tm);
}
