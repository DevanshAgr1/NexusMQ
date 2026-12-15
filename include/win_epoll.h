/**
 * @file win_epoll.h
 * @brief Epoll emulation for Windows 11 using Winsock2 WSAPoll.
 *
 * Implements epoll_create1, epoll_ctl, and epoll_wait using standard
 * Windows WSAPoll, allowing high-performance event-driven networking
 * without changing the Linux-based server event loop architecture.
 */

#pragma once

#if defined(_WIN32) || defined(_WIN64)

#include <winsock2.h>
#include <ws2tcpip.h>
#include <stdint.h>
#include <stdbool.h>
#include <errno.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ─── Epoll Types & Flags ────────────────────────────────────────────────── */

#define EPOLLIN        0x0001
#define EPOLLPRI       0x0002
#define EPOLLOUT       0x0004
#define EPOLLERR       0x0008
#define EPOLLHUP       0x0010
#define EPOLLRDNORM    0x0040
#define EPOLLRDBAND    0x0080
#define EPOLLWRNORM    0x0100
#define EPOLLWRBAND    0x0200
#define EPOLLMSG       0x0400
#define EPOLLRDHUP     0x2000
#define EPOLLEXCLUSIVE (1U << 28)
#define EPOLLWAKEUP    (1U << 29)
#define EPOLLONESHOT   (1U << 30)
#define EPOLLET        (1U << 31)

#define EPOLL_CTL_ADD  1
#define EPOLL_CTL_DEL  2
#define EPOLL_CTL_MOD  3

typedef union epoll_data {
    void    *ptr;
    int      fd;
    uint32_t u32;
    uint64_t u64;
} epoll_data_t;

struct epoll_event {
    uint32_t     events;
    epoll_data_t data;
};

#define WIN_MAX_EPOLL_INSTANCES 16
#define WIN_MAX_EPOLL_FDS       2048
#define WIN_EPOLL_BASE_FD       10000

typedef struct {
    int                 fd;
    struct epoll_event  event;
} win_epoll_slot_t;

typedef struct {
    bool             in_use;
    int              count;
    win_epoll_slot_t slots[WIN_MAX_EPOLL_FDS];
} win_epoll_table_t;

static win_epoll_table_t s_win_epolls[WIN_MAX_EPOLL_INSTANCES];

static inline int epoll_create1(int flags) {
    (void)flags;
    for (int i = 0; i < WIN_MAX_EPOLL_INSTANCES; i++) {
        if (!s_win_epolls[i].in_use) {
            s_win_epolls[i].in_use = true;
            s_win_epolls[i].count = 0;
            return WIN_EPOLL_BASE_FD + i;
        }
    }
    errno = EMFILE;
    return -1;
}

static inline int epoll_create(int size) {
    (void)size;
    return epoll_create1(0);
}

static inline win_epoll_table_t *win_get_epoll(int epfd) {
    int idx = epfd - WIN_EPOLL_BASE_FD;
    if (idx < 0 || idx >= WIN_MAX_EPOLL_INSTANCES || !s_win_epolls[idx].in_use) {
        return NULL;
    }
    return &s_win_epolls[idx];
}

static inline int epoll_ctl(int epfd, int op, int fd, struct epoll_event *event) {
    win_epoll_table_t *tbl = win_get_epoll(epfd);
    if (!tbl) {
        errno = EBADF;
        return -1;
    }

    if (op == EPOLL_CTL_ADD) {
        if (!event) { errno = EINVAL; return -1; }
        for (int i = 0; i < tbl->count; i++) {
            if (tbl->slots[i].fd == fd) {
                errno = EEXIST;
                return -1;
            }
        }
        if (tbl->count >= WIN_MAX_EPOLL_FDS) {
            errno = ENOMEM;
            return -1;
        }
        tbl->slots[tbl->count].fd = fd;
        tbl->slots[tbl->count].event = *event;
        tbl->count++;
        return 0;
    }
    else if (op == EPOLL_CTL_MOD) {
        if (!event) { errno = EINVAL; return -1; }
        for (int i = 0; i < tbl->count; i++) {
            if (tbl->slots[i].fd == fd) {
                tbl->slots[i].event = *event;
                return 0;
            }
        }
        errno = ENOENT;
        return -1;
    }
    else if (op == EPOLL_CTL_DEL) {
        for (int i = 0; i < tbl->count; i++) {
            if (tbl->slots[i].fd == fd) {
                tbl->slots[i] = tbl->slots[tbl->count - 1];
                tbl->count--;
                return 0;
            }
        }
        errno = ENOENT;
        return -1;
    }

    errno = EINVAL;
    return -1;
}

static inline int epoll_wait(int epfd, struct epoll_event *events, int maxevents, int timeout) {
    win_epoll_table_t *tbl = win_get_epoll(epfd);
    if (!tbl || !events || maxevents <= 0) {
        errno = EINVAL;
        return -1;
    }

    if (tbl->count == 0) {
        if (timeout > 0) Sleep(timeout);
        return 0;
    }

    WSAPOLLFD pollfds[WIN_MAX_EPOLL_FDS];
    int n_poll = tbl->count;
    if (n_poll > WIN_MAX_EPOLL_FDS) n_poll = WIN_MAX_EPOLL_FDS;

    for (int i = 0; i < n_poll; i++) {
        pollfds[i].fd = (SOCKET)tbl->slots[i].fd;
        pollfds[i].events = 0;
        uint32_t ev = tbl->slots[i].event.events;
        if (ev & (EPOLLIN | EPOLLPRI)) {
            pollfds[i].events |= (POLLIN | POLLRDNORM);
        }
        if (ev & EPOLLOUT) {
            pollfds[i].events |= (POLLOUT | POLLWRNORM);
        }
        pollfds[i].revents = 0;
    }

    int rc = WSAPoll(pollfds, n_poll, timeout);
    if (rc <= 0) {
        return rc;
    }

    int out_count = 0;
    for (int i = 0; i < n_poll && out_count < maxevents; i++) {
        if (pollfds[i].revents != 0) {
            uint32_t revs = 0;
            if (pollfds[i].revents & (POLLIN | POLLRDNORM)) revs |= EPOLLIN;
            if (pollfds[i].revents & (POLLOUT | POLLWRNORM)) revs |= EPOLLOUT;
            if (pollfds[i].revents & POLLERR) revs |= EPOLLERR;
            if (pollfds[i].revents & (POLLHUP | POLLNVAL)) revs |= (EPOLLHUP | EPOLLRDHUP);

            events[out_count].events = revs;
            events[out_count].data = tbl->slots[i].event.data;
            out_count++;
        }
    }

    return out_count;
}

static inline void win_epoll_close(int epfd) {
    int idx = epfd - WIN_EPOLL_BASE_FD;
    if (idx >= 0 && idx < WIN_MAX_EPOLL_INSTANCES) {
        s_win_epolls[idx].in_use = false;
        s_win_epolls[idx].count = 0;
    }
}

#ifdef __cplusplus
}
#endif

#endif /* _WIN32 || _WIN64 */
