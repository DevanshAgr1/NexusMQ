/**
 * @file win_compat.h
 * @brief Windows 11 Compatibility Layer for NexusMQ.
 *
 * Provides drop-in compatibility for POSIX / Linux APIs on Windows 11:
 *  - Winsock2 initialization & socket abstractions
 *  - Network byte-order conversions (be64toh, htobe64, etc.)
 *  - Sockets socketpair emulation for self-pipe trick
 *  - Process, thread, and timing utilities
 *  - Resource limits and file operations
 */

#pragma once

#if defined(_WIN32) || defined(_WIN64)

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif

#include <winsock2.h>
#include <windows.h>
#include <ws2tcpip.h>
#include <time.h>
#include <io.h>
#include <direct.h>
#include <process.h>
#include <stdlib.h>
#include <stdio.h>
#include <stdbool.h>
#include <stdint.h>
#include <errno.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ─── Endianness Macros ─────────────────────────────────────────────────── */
#ifndef htobe16
#  define htobe16(x) __builtin_bswap16(x)
#endif
#ifndef be16toh
#  define be16toh(x) __builtin_bswap16(x)
#endif
#ifndef htobe32
#  define htobe32(x) __builtin_bswap32(x)
#endif
#ifndef be32toh
#  define be32toh(x) __builtin_bswap32(x)
#endif
#ifndef htobe64
#  define htobe64(x) __builtin_bswap64(x)
#endif
#ifndef be64toh
#  define be64toh(x) __builtin_bswap64(x)
#endif

#ifndef MSG_NOSIGNAL
#  define MSG_NOSIGNAL 0
#endif

static inline struct tm *win_localtime_r(const time_t *timep, struct tm *result) {
    if (!timep || !result) return NULL;
    if (localtime_s(result, timep) == 0) {
        return result;
    }
    return NULL;
}
#ifndef localtime_r
#define localtime_r win_localtime_r
#endif

/* ─── Filesystem & Process Shims ────────────────────────────────────────── */
#define getpid() _getpid()

static inline int win_mkdir(const char *path, int mode) {
    (void)mode;
    return _mkdir(path);
}
#define mkdir(p, m) win_mkdir(p, m)

#ifndef fsync
#  define fsync(fd) _commit(fd)
#endif

static inline int win_shm_unlink(const char *name) {
    (void)name;
    return 0;
}
#define shm_unlink(n) win_shm_unlink(n)

/* ─── Resource Limits Shims ─────────────────────────────────────────────── */
#define RLIMIT_NOFILE 7
struct rlimit {
    uint64_t rlim_cur;
    uint64_t rlim_max;
};

static inline int getrlimit(int resource, struct rlimit *rlp) {
    (void)resource;
    if (rlp) {
        rlp->rlim_cur = 8192;
        rlp->rlim_max = 8192;
    }
    return 0;
}

static inline int setrlimit(int resource, const struct rlimit *rlp) {
    (void)resource;
    (void)rlp;
    return 0;
}

/* ─── Winsock Initialization ────────────────────────────────────────────── */
static inline void win_sock_init(void) {
    static int s_initialized = 0;
    if (!s_initialized) {
        WSADATA wsa;
        if (WSAStartup(MAKEWORD(2, 2), &wsa) == 0) {
            s_initialized = 1;
        }
    }
}

/* ─── Sockets Helpers ───────────────────────────────────────────────────── */
static inline int win_set_nonblocking(int fd) {
    u_long mode = 1;
    return ioctlsocket((SOCKET)fd, FIONBIO, &mode);
}

/* Socketpair emulation using loopback TCP */
static inline int win_socketpair(int sv[2]) {
    win_sock_init();
    SOCKET listener = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (listener == INVALID_SOCKET) return -1;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;

    if (bind(listener, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        closesocket(listener);
        return -1;
    }

    socklen_t addr_len = sizeof(addr);
    if (getsockname(listener, (struct sockaddr *)&addr, &addr_len) != 0) {
        closesocket(listener);
        return -1;
    }

    if (listen(listener, 1) != 0) {
        closesocket(listener);
        return -1;
    }

    SOCKET client = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (client == INVALID_SOCKET) {
        closesocket(listener);
        return -1;
    }

    if (connect(client, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        closesocket(client);
        closesocket(listener);
        return -1;
    }

    SOCKET server = accept(listener, NULL, NULL);
    closesocket(listener);
    if (server == INVALID_SOCKET) {
        closesocket(client);
        return -1;
    }

    u_long mode = 1;
    ioctlsocket(client, FIONBIO, &mode);
    ioctlsocket(server, FIONBIO, &mode);

    sv[0] = (int)server;
    sv[1] = (int)client;
    return 0;
}

#ifdef __cplusplus
}
#endif

#endif /* _WIN32 || _WIN64 */
