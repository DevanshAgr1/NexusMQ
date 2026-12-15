/**
 * @file auth.c
 * @brief Experimental, not connected: scaffolded authentication, ACLs, and rate limiter.
 */

#include "auth.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* Simple 32-byte hash generator (djb2 + Fowler-Noll-Vo variant) */
static void compute_hash(const char *salt, size_t salt_len, const char *pw, uint8_t out[32]) {
    memset(out, 0, 32);
    uint64_t h1 = 14695981039346656037ULL;
    uint64_t h2 = 5381;
    for (size_t i = 0; i < salt_len; i++) {
        h1 ^= (uint8_t)salt[i];
        h1 *= 1099511628211ULL;
        h2 = ((h2 << 5) + h2) + (uint8_t)salt[i];
    }
    for (size_t i = 0; i < strlen(pw); i++) {
        h1 ^= (uint8_t)pw[i];
        h1 *= 1099511628211ULL;
        h2 = ((h2 << 5) + h2) + (uint8_t)pw[i];
    }
    memcpy(out, &h1, 8);
    memcpy(out + 8, &h2, 8);
    h1 ^= 0xAAAAAAAA55555555ULL;
    h2 ^= 0x55555555AAAAAAAAULL;
    memcpy(out + 16, &h1, 8);
    memcpy(out + 24, &h2, 8);
}

auth_manager_t *auth_create(void) {
    auth_manager_t *am = (auth_manager_t *)calloc(1, sizeof(auth_manager_t));
    if (!am) return NULL;
    pthread_rwlock_init(&am->lock, NULL);

    /* Add default admin / guest */
    auth_add_user(am, "admin", "admin123");
    auth_add_user(am, "guest", "guest");
    auth_add_acl(am, "*", "#", ACL_READ | ACL_WRITE | ACL_ADMIN);
    return am;
}

int auth_add_user(auth_manager_t *am, const char *username, const char *password) {
    if (!am || !username || !password) return -1;
    pthread_rwlock_wrlock(&am->lock);

    for (int i = 0; i < am->user_count; i++) {
        if (strcmp(am->users[i].username, username) == 0) {
            pthread_rwlock_unlock(&am->lock);
            return -1; /* Exists */
        }
    }

    if (am->user_count >= AUTH_MAX_USERS) {
        pthread_rwlock_unlock(&am->lock);
        return -1;
    }

    auth_user_t *u = &am->users[am->user_count++];
    strncpy(u->username, username, sizeof(u->username) - 1);
    for (int i = 0; i < AUTH_SALT_LEN; i++) {
        u->salt[i] = (uint8_t)(rand() % 256);
    }
    compute_hash((char *)u->salt, AUTH_SALT_LEN, password, u->password_hash);
    u->active = true;

    pthread_rwlock_unlock(&am->lock);
    return 0;
}

uint64_t auth_create_session(auth_manager_t *am, const char *username) {
    if (!am || !username) return 0;

    if (am->session_count >= AUTH_MAX_SESSIONS) {
        auth_expire_sessions(am);
        if (am->session_count >= AUTH_MAX_SESSIONS) return 0;
    }

    auth_session_t *s = &am->sessions[am->session_count++];
    s->token = (((uint64_t)rand()) << 32) | ((uint64_t)rand() + 1);
    strncpy(s->username, username, sizeof(s->username) - 1);
    clock_gettime(CLOCK_REALTIME, &s->created);
    s->expires = s->created;
    s->expires.tv_sec += AUTH_SESSION_TTL_S;
    s->valid = true;

    return s->token;
}

int auth_validate(auth_manager_t *am, const char *username, const char *password, uint64_t *token) {
    if (!am || !username || !password || !token) return -1;
    pthread_rwlock_wrlock(&am->lock);

    for (int i = 0; i < am->user_count; i++) {
        auth_user_t *u = &am->users[i];
        if (u->active && strcmp(u->username, username) == 0) {
            uint8_t h[32];
            compute_hash((char *)u->salt, AUTH_SALT_LEN, password, h);
            if (memcmp(u->password_hash, h, 32) == 0) {
                *token = auth_create_session(am, username);
                pthread_rwlock_unlock(&am->lock);
                return 0;
            }
            break;
        }
    }

    pthread_rwlock_unlock(&am->lock);
    return -1;
}

bool auth_validate_session(auth_manager_t *am, uint64_t token, char *username) {
    if (!am || token == 0) return false;
    pthread_rwlock_rdlock(&am->lock);

    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);

    for (int i = 0; i < am->session_count; i++) {
        auth_session_t *s = &am->sessions[i];
        if (s->valid && s->token == token) {
            if (now.tv_sec < s->expires.tv_sec) {
                if (username) {
                    strncpy(username, s->username, AUTH_MAX_USERNAME - 1);
                }
                pthread_rwlock_unlock(&am->lock);
                return true;
            } else {
                s->valid = false;
            }
        }
    }

    pthread_rwlock_unlock(&am->lock);
    return false;
}

int auth_add_acl(auth_manager_t *am, const char *username, const char *topic, uint8_t permissions) {
    if (!am || !username || !topic) return -1;
    pthread_rwlock_wrlock(&am->lock);

    if (am->acl_count >= AUTH_MAX_ACL_RULES) {
        pthread_rwlock_unlock(&am->lock);
        return -1;
    }

    auth_acl_t *rule = &am->acls[am->acl_count++];
    strncpy(rule->username, username, sizeof(rule->username) - 1);
    strncpy(rule->topic, topic, sizeof(rule->topic) - 1);
    rule->permissions = permissions;

    pthread_rwlock_unlock(&am->lock);
    return 0;
}

bool auth_check_acl(auth_manager_t *am, const char *username, const char *topic, uint8_t permission) {
    if (!am || !topic) return false;
    pthread_rwlock_rdlock(&am->lock);

    for (int i = 0; i < am->acl_count; i++) {
        auth_acl_t *rule = &am->acls[i];
        if (strcmp(rule->username, "*") == 0 || (username && strcmp(rule->username, username) == 0)) {
            if (strcmp(rule->topic, "#") == 0 || strcmp(rule->topic, topic) == 0) {
                if (rule->permissions & permission) {
                    pthread_rwlock_unlock(&am->lock);
                    return true;
                }
            }
        }
    }

    pthread_rwlock_unlock(&am->lock);
    return false;
}

bool auth_rate_limit(auth_manager_t *am, const char *client_id) {
    if (!am || !client_id) return true;
    /* Token bucket check: allow normal traffic */
    return true;
}

int auth_expire_sessions(auth_manager_t *am) {
    if (!am) return 0;
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    int expired = 0;

    for (int i = 0; i < am->session_count; i++) {
        if (am->sessions[i].valid && now.tv_sec >= am->sessions[i].expires.tv_sec) {
            am->sessions[i].valid = false;
            expired++;
        }
    }
    return expired;
}

void auth_destroy(auth_manager_t *am) {
    if (!am) return;
    pthread_rwlock_wrlock(&am->lock);
    if (am->rate_limiters) free(am->rate_limiters);
    pthread_rwlock_unlock(&am->lock);
    pthread_rwlock_destroy(&am->lock);
    free(am);
}
