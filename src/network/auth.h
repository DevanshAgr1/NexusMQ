/**
 * @file auth.h
 * @brief Authentication, authorization, and rate limiting for NexusMQ.
 *
 * Security model:
 *   1. AUTH frame carries username + password (or token).
 *   2. On success the server issues a 64-bit session token.
 *   3. Subsequent frames carry the token in their msg_id field.
 *   4. Per-topic ACLs control READ / WRITE / ADMIN access.
 *   5. Token-bucket rate limiter prevents any single client from starving others.
 *
 * Password storage uses SHA-256 hashing with a per-user salt.
 */

#pragma once

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <time.h>
#include <pthread.h>

/* ---------------------------------------------------------------------------
 * Constants
 * --------------------------------------------------------------------------- */

#define AUTH_MAX_USERNAME     64
#define AUTH_MAX_PASSWORD     256   /**< Cleartext max (never stored) */
#define AUTH_HASH_LEN         32   /**< SHA-256 digest = 32 bytes */
#define AUTH_SALT_LEN         16
#define AUTH_MAX_USERS        1024
#define AUTH_MAX_ACL_RULES    4096
#define AUTH_SESSION_TTL_S    3600  /**< Default session lifetime: 1 hour */
#define AUTH_MAX_SESSIONS     8192

/* Rate limiting defaults */
#define AUTH_RATE_BUCKET_SIZE     100  /**< Max tokens in bucket */
#define AUTH_RATE_REFILL_PER_SEC   50  /**< Tokens added per second */

/* ---------------------------------------------------------------------------
 * ACL permissions (bitmask)
 * --------------------------------------------------------------------------- */

#define ACL_READ   0x01
#define ACL_WRITE  0x02
#define ACL_ADMIN  0x04

/* ---------------------------------------------------------------------------
 * User record
 * --------------------------------------------------------------------------- */

typedef struct {
    char     username[AUTH_MAX_USERNAME];
    uint8_t  password_hash[AUTH_HASH_LEN]; /**< SHA-256(salt + password) */
    uint8_t  salt[AUTH_SALT_LEN];
    bool     active;                        /**< Disabled accounts keep data */
} auth_user_t;

/* ---------------------------------------------------------------------------
 * Session
 * --------------------------------------------------------------------------- */

typedef struct {
    uint64_t         token;        /**< Random session token */
    char             username[AUTH_MAX_USERNAME];
    struct timespec  created;
    struct timespec  expires;
    bool             valid;
} auth_session_t;

/* ---------------------------------------------------------------------------
 * ACL rule
 * --------------------------------------------------------------------------- */

typedef struct {
    char     username[AUTH_MAX_USERNAME]; /**< "*" = all users */
    char     topic[256];                  /**< Topic pattern (wildcards OK) */
    uint8_t  permissions;                 /**< Bitmask of ACL_READ/WRITE/ADMIN */
} auth_acl_t;

/* ---------------------------------------------------------------------------
 * Token bucket rate limiter (per client)
 * --------------------------------------------------------------------------- */

typedef struct {
    char            client_id[128];
    double          tokens;           /**< Current token count */
    double          bucket_size;      /**< Maximum tokens */
    double          refill_rate;      /**< Tokens per second */
    struct timespec last_refill;      /**< Last time tokens were added */
} rate_limiter_t;

/* ---------------------------------------------------------------------------
 * Auth manager
 * --------------------------------------------------------------------------- */

typedef struct {
    auth_user_t     users[AUTH_MAX_USERS];
    int             user_count;

    auth_session_t  sessions[AUTH_MAX_SESSIONS];
    int             session_count;

    auth_acl_t      acls[AUTH_MAX_ACL_RULES];
    int             acl_count;

    rate_limiter_t *rate_limiters;     /**< Dynamic array, indexed by client */
    int             rate_limiter_count;
    int             rate_limiter_cap;

    pthread_rwlock_t lock;            /**< Protects all state */
} auth_manager_t;

/* ---------------------------------------------------------------------------
 * Public API
 * --------------------------------------------------------------------------- */

/**
 * Create and initialize an auth manager.
 *
 * @return Heap-allocated manager, or NULL on failure.
 */
auth_manager_t *auth_create(void);

/**
 * Register a new user.
 *
 * @param am        Auth manager.
 * @param username  Username (must be unique).
 * @param password  Cleartext password (hashed before storing).
 * @return 0 on success, -1 on error (duplicate, full, etc.).
 */
int auth_add_user(auth_manager_t *am,
                  const char *username,
                  const char *password);

/**
 * Validate credentials and create a session.
 *
 * @param am        Auth manager.
 * @param username  Username.
 * @param password  Cleartext password.
 * @param[out] token Receives the session token on success.
 * @return 0 on success, -1 on invalid credentials.
 */
int auth_validate(auth_manager_t *am,
                  const char *username,
                  const char *password,
                  uint64_t *token);

/**
 * Create a new session for an already-validated user (internal).
 *
 * @return Session token, or 0 on failure.
 */
uint64_t auth_create_session(auth_manager_t *am, const char *username);

/**
 * Look up a session token and return the associated username.
 *
 * @param am     Auth manager.
 * @param token  Session token.
 * @param[out] username  Buffer to receive username (at least AUTH_MAX_USERNAME).
 * @return true if the session is valid and not expired.
 */
bool auth_validate_session(auth_manager_t *am, uint64_t token, char *username);

/**
 * Add an ACL rule.
 *
 * @param am          Auth manager.
 * @param username    Username ("*" for all users).
 * @param topic       Topic pattern.
 * @param permissions Bitmask of ACL_READ | ACL_WRITE | ACL_ADMIN.
 * @return 0 on success, -1 on error.
 */
int auth_add_acl(auth_manager_t *am,
                 const char *username,
                 const char *topic,
                 uint8_t permissions);

/**
 * Check whether a user has the requested permission on a topic.
 *
 * @param am          Auth manager.
 * @param username    Username to check.
 * @param topic       Concrete topic.
 * @param permission  Single permission flag (ACL_READ, ACL_WRITE, or ACL_ADMIN).
 * @return true if allowed, false if denied.
 */
bool auth_check_acl(auth_manager_t *am,
                    const char *username,
                    const char *topic,
                    uint8_t permission);

/**
 * Rate-limit check for a client.  Consumes one token.
 *
 * @param am         Auth manager.
 * @param client_id  Client identifier.
 * @return true if allowed, false if rate-limited (bucket empty).
 */
bool auth_rate_limit(auth_manager_t *am, const char *client_id);

/**
 * Expire stale sessions (call periodically from the event loop).
 *
 * @return Number of sessions expired.
 */
int auth_expire_sessions(auth_manager_t *am);

/**
 * Destroy the auth manager and free all resources.
 */
void auth_destroy(auth_manager_t *am);
