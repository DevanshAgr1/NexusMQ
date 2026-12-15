/**
 * @file server.c
 * @brief NexusMQ broker server — epoll-based TCP/Unix socket event loop.
 */

#include "server.h"
#include "protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>

#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#include "win_epoll.h"
#define close(s) closesocket(s)
#define read(s, b, n) recv((SOCKET)(s), (char *)(b), (int)(n), 0)
#define write(s, b, n) send((SOCKET)(s), (const char *)(b), (int)(n), 0)
static int set_nonblocking(int fd) {
    return win_set_nonblocking(fd);
}
#else
#include <fcntl.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <sys/un.h>

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}
#endif

static nmq_server_t *g_active_server = NULL;

void server_config_default(server_config_t *cfg) {
    if (!cfg) return;
    memset(cfg, 0, sizeof(*cfg));
    cfg->tcp_port = SERVER_DEFAULT_TCP_PORT;
    strncpy(cfg->unix_path, SERVER_UNIX_SOCK_PATH, sizeof(cfg->unix_path) - 1);
    cfg->udp_port = 7655;
    cfg->max_connections = SERVER_DEFAULT_MAX_CONNS;
    cfg->backlog = SERVER_DEFAULT_BACKLOG;
    cfg->enable_tcp = true;
#if defined(_WIN32) || defined(_WIN64)
    cfg->enable_unix = false;
#else
    cfg->enable_unix = true;
#endif
    cfg->enable_udp = false;
}

nmq_server_t *server_create(const server_config_t *config) {
    nmq_server_t *srv = (nmq_server_t *)calloc(1, sizeof(nmq_server_t));
    if (!srv) return NULL;

    if (config) {
        srv->config = *config;
    } else {
        server_config_default(&srv->config);
    }

    srv->tcp_listen_fd = -1;
    srv->unix_listen_fd = -1;
    srv->udp_fd = -1;
    srv->epoll_fd = -1;
    srv->signal_pipe[0] = -1;
    srv->signal_pipe[1] = -1;

    srv->connections = (nmq_connection_t **)calloc(srv->config.max_connections, sizeof(nmq_connection_t *));
    if (!srv->connections) {
        free(srv);
        return NULL;
    }

    return srv;
}

static void sig_handler(int sig) {
    (void)sig;
    if (g_active_server && g_active_server->signal_pipe[1] >= 0) {
        char ch = 'q';
        ssize_t w = write(g_active_server->signal_pipe[1], &ch, 1);
        (void)w;
    }
}

void server_install_signal_handlers(nmq_server_t *server) {
    g_active_server = server;
#if defined(_WIN32) || defined(_WIN64)
    signal(SIGTERM, sig_handler);
    signal(SIGINT, sig_handler);
#else
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sig_handler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
#endif
}

static int init_tcp_listener(nmq_server_t *server) {
#if defined(_WIN32) || defined(_WIN64)
    win_sock_init();
#endif
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, (const char *)&opt, sizeof(opt));
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, (const char *)&opt, sizeof(opt));
#endif

    if (set_nonblocking(fd) < 0) {
        close(fd);
        return -1;
    }

    struct sockaddr_in sin;
    memset(&sin, 0, sizeof(sin));
    sin.sin_family = AF_INET;
    sin.sin_addr.s_addr = htonl(INADDR_ANY);
    sin.sin_port = htons(server->config.tcp_port);

    if (bind(fd, (struct sockaddr *)&sin, sizeof(sin)) < 0) {
        close(fd);
        return -1;
    }

    if (listen(fd, server->config.backlog) < 0) {
        close(fd);
        return -1;
    }

    return fd;
}

static int init_unix_listener(nmq_server_t *server) {
#if defined(_WIN32) || defined(_WIN64)
    (void)server;
    return -1;
#else
    if (strlen(server->config.unix_path) == 0) return -1;
    unlink(server->config.unix_path);

    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    if (set_nonblocking(fd) < 0) {
        close(fd);
        return -1;
    }

    struct sockaddr_un sun;
    memset(&sun, 0, sizeof(sun));
    sun.sun_family = AF_UNIX;
    strncpy(sun.sun_path, server->config.unix_path, sizeof(sun.sun_path) - 1);

    if (bind(fd, (struct sockaddr *)&sun, sizeof(sun)) < 0) {
        close(fd);
        return -1;
    }

    if (listen(fd, server->config.backlog) < 0) {
        close(fd);
        return -1;
    }

    return fd;
#endif
}

static void handle_accept(nmq_server_t *server, int listen_fd) {
    while (1) {
        struct sockaddr_storage ss;
        socklen_t slen = sizeof(ss);
        int client_fd = accept(listen_fd, (struct sockaddr *)&ss, &slen);
        if (client_fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            break;
        }

        if (client_fd >= server->config.max_connections) {
            close(client_fd);
            server->total_rejected++;
            continue;
        }

        set_nonblocking(client_fd);
        int nodelay = 1;
        setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, (const char *)&nodelay, sizeof(nodelay));

        nmq_connection_t *conn = conn_create(client_fd, (struct sockaddr *)&ss, slen);
        if (!conn) {
            close(client_fd);
            server->total_rejected++;
            continue;
        }

        if (server->on_connect && !server->on_connect(conn, server->user_data)) {
            conn_destroy(conn);
            server->total_rejected++;
            continue;
        }

        struct epoll_event ev;
        memset(&ev, 0, sizeof(ev));
        ev.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
        ev.data.fd = client_fd;
        if (epoll_ctl(server->epoll_fd, EPOLL_CTL_ADD, client_fd, &ev) < 0) {
            conn_destroy(conn);
            continue;
        }

        server->connections[client_fd] = conn;
        server->connection_count++;
        server->total_accepted++;
    }
}

static void update_conn_poll_events(nmq_server_t *server, nmq_connection_t *conn) {
    if (!server || !conn || conn->fd < 0) return;
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
    if (conn_buffer_readable(&conn->write_buf) > 0) {
        ev.events |= EPOLLOUT;
    }
    ev.data.fd = conn->fd;
    epoll_ctl(server->epoll_fd, EPOLL_CTL_MOD, conn->fd, &ev);
}

static void handle_client_io(nmq_server_t *server, int fd, uint32_t events) {
    if (fd < 0 || fd >= server->config.max_connections) return;
    nmq_connection_t *conn = server->connections[fd];
    if (!conn) return;

    bool should_close = false;

    if (events & EPOLLIN) {
        while (1) {
            ssize_t n = conn_recv(conn);
            if (n > 0) {
                server->total_bytes_in += (uint64_t)n;
                /* Try dispatching complete frames */
                while (conn_buffer_readable(&conn->read_buf) >= NMQ_HEADER_SIZE) {
                    nmq_header_t hdr;
                    uint8_t hdr_bytes[NMQ_HEADER_SIZE];
                    memcpy(hdr_bytes, conn->read_buf.data + conn->read_buf.read_pos, NMQ_HEADER_SIZE);
                    if (protocol_decode_header(hdr_bytes, &hdr) != 0) {
                        /* Invalid magic header */
                        server_kick(server, conn);
                        return;
                    }
                    uint32_t plen = ntohl(hdr.payload_len);
                    if (plen > NMQ_MAX_PAYLOAD) {
                        server_kick(server, conn);
                        return;
                    }
                    size_t total_frame = NMQ_HEADER_SIZE + plen;
                    if (conn_buffer_readable(&conn->read_buf) < total_frame) {
                        break; /* Wait for full message */
                    }

                    uint8_t *frame_data = (uint8_t *)malloc(total_frame);
                    if (frame_data) {
                        conn_buffer_read(&conn->read_buf, frame_data, total_frame);
                        if (server->on_message) {
                            server->on_message(conn, frame_data, total_frame, server->user_data);
                        }
                        free(frame_data);
                    } else {
                        break;
                    }
                }
            } else if (n == 0) {
                should_close = true;
                break;
            } else {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    break;
                }
                should_close = true;
                break;
            }
        }
    }

    /* Flush outbound responses queued by on_message or previous EPOLLOUT */
    if ((events & EPOLLOUT) || conn_buffer_readable(&conn->write_buf) > 0) {
        ssize_t sent = conn_flush(conn);
        if (sent > 0) {
            server->total_bytes_out += (uint64_t)sent;
        }
        update_conn_poll_events(server, conn);
    }

    if (should_close || (events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP))) {
        server_kick(server, conn);
        return;
    }
}

int server_start(nmq_server_t *server) {
    if (!server) return -1;

    server->epoll_fd = epoll_create1(0);
    if (server->epoll_fd < 0) return -1;

    /* Create self-pipe for interrupt */
#if defined(_WIN32) || defined(_WIN64)
    if (win_socketpair(server->signal_pipe) == 0) {
        struct epoll_event ev;
        memset(&ev, 0, sizeof(ev));
        ev.events = EPOLLIN;
        ev.data.fd = server->signal_pipe[0];
        epoll_ctl(server->epoll_fd, EPOLL_CTL_ADD, server->signal_pipe[0], &ev);
    }
#else
    if (pipe(server->signal_pipe) == 0) {
        set_nonblocking(server->signal_pipe[0]);
        set_nonblocking(server->signal_pipe[1]);
        struct epoll_event ev;
        memset(&ev, 0, sizeof(ev));
        ev.events = EPOLLIN;
        ev.data.fd = server->signal_pipe[0];
        epoll_ctl(server->epoll_fd, EPOLL_CTL_ADD, server->signal_pipe[0], &ev);
    }
#endif

    if (server->config.enable_tcp) {
        server->tcp_listen_fd = init_tcp_listener(server);
        if (server->tcp_listen_fd >= 0) {
            struct epoll_event ev;
            memset(&ev, 0, sizeof(ev));
            ev.events = EPOLLIN | EPOLLET;
            ev.data.fd = server->tcp_listen_fd;
            epoll_ctl(server->epoll_fd, EPOLL_CTL_ADD, server->tcp_listen_fd, &ev);
        }
    }

    if (server->config.enable_unix) {
        server->unix_listen_fd = init_unix_listener(server);
        if (server->unix_listen_fd >= 0) {
            struct epoll_event ev;
            memset(&ev, 0, sizeof(ev));
            ev.events = EPOLLIN | EPOLLET;
            ev.data.fd = server->unix_listen_fd;
            epoll_ctl(server->epoll_fd, EPOLL_CTL_ADD, server->unix_listen_fd, &ev);
        }
    }

    server->running = true;

    while (server->running) {
        int n = epoll_wait(server->epoll_fd, server->events, SERVER_MAX_EVENTS, 100);
        if (n < 0) {
            if (errno == EINTR) continue;
            break;
        }

        for (int i = 0; i < n; i++) {
            int fd = server->events[i].data.fd;
            uint32_t evs = server->events[i].events;

            if (fd == server->signal_pipe[0]) {
                char ch;
                while (read(server->signal_pipe[0], &ch, 1) > 0);
                server->running = false;
                break;
            } else if (fd == server->tcp_listen_fd || fd == server->unix_listen_fd) {
                handle_accept(server, fd);
            } else {
                handle_client_io(server, fd, evs);
            }
        }
    }

    return 0;
}

void server_stop(nmq_server_t *server) {
    if (!server) return;
    server->running = false;
    if (server->signal_pipe[1] >= 0) {
        char ch = 'q';
        ssize_t w = write(server->signal_pipe[1], &ch, 1);
        (void)w;
    }
}

void server_set_callbacks(nmq_server_t *server,
                          server_on_connect_fn on_connect,
                          server_on_disconnect_fn on_disconnect,
                          server_on_message_fn on_message,
                          void *user_data) {
    if (!server) return;
    server->on_connect = on_connect;
    server->on_disconnect = on_disconnect;
    server->on_message = on_message;
    server->user_data = user_data;
}

int server_send(nmq_server_t *server, nmq_connection_t *conn,
                const void *data, size_t len) {
    (void)server;
    if (!conn) return -1;
    return conn_send(conn, data, len);
}

void server_broadcast(nmq_server_t *server, const void *data, size_t len) {
    if (!server || !data || len == 0) return;
    for (int i = 0; i < server->config.max_connections; i++) {
        nmq_connection_t *c = server->connections[i];
        if (c && (c->state == CONN_STATE_READY || c->state == CONN_STATE_SUBSCRIBED)) {
            conn_send(c, data, len);
        }
    }
}

void server_kick(nmq_server_t *server, nmq_connection_t *conn) {
    if (!server || !conn) return;
    int fd = conn->fd;
    if (server->on_disconnect) {
        server->on_disconnect(conn, server->user_data);
    }
    epoll_ctl(server->epoll_fd, EPOLL_CTL_DEL, fd, NULL);
    server->connections[fd] = NULL;
    server->connection_count--;
    conn_destroy(conn);
}

void server_get_stats(const nmq_server_t *server, server_stats_t *out) {
    if (!server || !out) return;
    out->active_connections = server->connection_count;
    out->total_accepted = server->total_accepted;
    out->total_rejected = server->total_rejected;
    out->total_bytes_in = server->total_bytes_in;
    out->total_bytes_out = server->total_bytes_out;
}

void server_destroy(nmq_server_t *server) {
    if (!server) return;
    server_stop(server);
    if (server->connections) {
        for (int i = 0; i < server->config.max_connections; i++) {
            if (server->connections[i]) {
                conn_destroy(server->connections[i]);
            }
        }
        free(server->connections);
    }
    if (server->tcp_listen_fd >= 0) close(server->tcp_listen_fd);
    if (server->unix_listen_fd >= 0) {
        close(server->unix_listen_fd);
        unlink(server->config.unix_path);
    }
    if (server->signal_pipe[0] >= 0) close(server->signal_pipe[0]);
    if (server->signal_pipe[1] >= 0) close(server->signal_pipe[1]);
#if defined(_WIN32) || defined(_WIN64)
    if (server->epoll_fd >= 0) win_epoll_close(server->epoll_fd);
#else
    if (server->epoll_fd >= 0) close(server->epoll_fd);
#endif
    free(server);
}
