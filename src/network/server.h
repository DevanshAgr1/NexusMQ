/**
 * @file server.h
 * @brief NexusMQ broker server — epoll-based TCP/Unix/UDP event loop.
 *
 * The server is the top-level networking component.  It owns the listening
 * sockets, the epoll instance, and the connection table.  On each iteration
 * of the event loop it:
 *
 *  1. epoll_wait() for ready file descriptors.
 *  2. Dispatch to accept, read, or write handlers.
 *  3. Check for heartbeat timeouts, enqueue outbound data.
 *
 * Design notes:
 * - Edge-triggered epoll (EPOLLET) for maximum throughput; every read/write
 *   handler must loop until EAGAIN.
 * - Non-blocking sockets throughout; no worker threads in the hot path.
 * - Connection pool pre-allocates structs to avoid malloc in accept().
 */

#pragma once

#include <stdint.h>
#include <stdbool.h>
#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#include "win_epoll.h"
#else
#include <sys/epoll.h>
#include <netinet/in.h>
#endif

#include "connection.h"

/* ---------------------------------------------------------------------------
 * Compile-time defaults
 * --------------------------------------------------------------------------- */

#define SERVER_DEFAULT_TCP_PORT     7654
#define SERVER_DEFAULT_MAX_CONNS    65536
#define SERVER_DEFAULT_BACKLOG      512
#define SERVER_MAX_EVENTS           256
#define SERVER_UNIX_SOCK_PATH       "/tmp/nexusmq.sock"

/* ---------------------------------------------------------------------------
 * Callback typedefs — the server invokes these on connection events
 * --------------------------------------------------------------------------- */

/** Called when a new client connects.  Return false to reject. */
typedef bool (*server_on_connect_fn)(nmq_connection_t *conn, void *user_data);

/** Called when a client disconnects (or is timed out). */
typedef void (*server_on_disconnect_fn)(nmq_connection_t *conn, void *user_data);

/** Called when a complete protocol frame has been received. */
typedef void (*server_on_message_fn)(nmq_connection_t *conn,
                                     const uint8_t *data,
                                     size_t len,
                                     void *user_data);

/* ---------------------------------------------------------------------------
 * Server configuration
 * --------------------------------------------------------------------------- */

typedef struct {
    uint16_t  tcp_port;         /**< TCP listen port (0 = disabled) */
    char      unix_path[256];   /**< Unix socket path ("" = disabled) */
    uint16_t  udp_port;         /**< UDP discovery port (0 = disabled) */
    int       max_connections;  /**< Max simultaneous connections */
    int       backlog;          /**< listen() backlog */
    bool      enable_tcp;
    bool      enable_unix;
    bool      enable_udp;
} server_config_t;

/* ---------------------------------------------------------------------------
 * Server handle (opaque internals)
 * --------------------------------------------------------------------------- */

typedef struct {
    /* ── Configuration ──────────────────────────────────────────────── */
    server_config_t   config;

    /* ── Listening sockets ──────────────────────────────────────────── */
    int               tcp_listen_fd;    /**< TCP listener (-1 if disabled) */
    int               unix_listen_fd;   /**< Unix listener (-1 if disabled) */
    int               udp_fd;           /**< UDP socket (-1 if disabled) */

    /* ── epoll ──────────────────────────────────────────────────────── */
    int               epoll_fd;
    struct epoll_event events[SERVER_MAX_EVENTS];

    /* ── Connection table ───────────────────────────────────────────── */
    nmq_connection_t **connections;      /**< fd-indexed sparse array */
    int                connection_count; /**< Current live connections */

    /* ── Event callbacks ────────────────────────────────────────────── */
    server_on_connect_fn    on_connect;
    server_on_disconnect_fn on_disconnect;
    server_on_message_fn    on_message;
    void                   *user_data;

    /* ── Control ────────────────────────────────────────────────────── */
    volatile bool      running;         /**< Set to false for shutdown */
    int                signal_pipe[2];  /**< Self-pipe for SIGTERM/SIGINT */

    /* ── Statistics ─────────────────────────────────────────────────── */
    uint64_t           total_accepted;
    uint64_t           total_rejected;
    uint64_t           total_bytes_in;
    uint64_t           total_bytes_out;
} nmq_server_t;

/* ---------------------------------------------------------------------------
 * Server statistics snapshot
 * --------------------------------------------------------------------------- */

typedef struct {
    int       active_connections;
    uint64_t  total_accepted;
    uint64_t  total_rejected;
    uint64_t  total_bytes_in;
    uint64_t  total_bytes_out;
} server_stats_t;

/* ---------------------------------------------------------------------------
 * Public API
 * --------------------------------------------------------------------------- */

/**
 * Fill a config struct with sensible defaults.
 */
void server_config_default(server_config_t *cfg);

/**
 * Create a new server with the given configuration.
 *
 * Does NOT start listening or accepting — call server_start() for that.
 *
 * @return Heap-allocated server, or NULL on failure.
 */
nmq_server_t *server_create(const server_config_t *config);

/**
 * Start the server: bind, listen, enter the epoll event loop.
 *
 * This call **blocks** until server_stop() is invoked (from a signal handler
 * or another thread).
 *
 * @return 0 on clean shutdown, -1 on error.
 */
int server_start(nmq_server_t *server);

/**
 * Signal the server to stop.  Safe to call from a signal handler.
 */
void server_stop(nmq_server_t *server);

/**
 * Register event callbacks.
 */
void server_set_callbacks(nmq_server_t *server,
                          server_on_connect_fn    on_connect,
                          server_on_disconnect_fn on_disconnect,
                          server_on_message_fn    on_message,
                          void *user_data);

/**
 * Send data to a specific connection (queues in its write buffer).
 */
int server_send(nmq_server_t *server, nmq_connection_t *conn,
                const void *data, size_t len);

/**
 * Broadcast data to all connections in READY or SUBSCRIBED state.
 */
void server_broadcast(nmq_server_t *server, const void *data, size_t len);

/**
 * Kick a connection (close immediately).
 */
void server_kick(nmq_server_t *server, nmq_connection_t *conn);

/**
 * Get a snapshot of server statistics.
 */
void server_get_stats(const nmq_server_t *server, server_stats_t *out);

/**
 * Destroy the server: close all connections and free all resources.
 *
 * The server must be stopped first.
 */
void server_destroy(nmq_server_t *server);

/**
 * Install SIGTERM/SIGINT handlers that call server_stop() on the given server.
 */
void server_install_signal_handlers(nmq_server_t *server);
