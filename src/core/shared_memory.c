/**
 * @file shared_memory.c
 * @brief Shared memory management implementation for Linux and Windows 11.
 *
 * Supports both:
 *   - Windows 11 named file mapping (CreateFileMappingA / MapViewOfFile)
 *   - Linux POSIX shared memory (shm_open / mmap / shm_unlink)
 */

#include "shared_memory.h"

#include <assert.h>
#include <errno.h>
#include <string.h>
#include <stdio.h>
#include <stdlib.h>

#if defined(_WIN32) || defined(_WIN64)
#include <windows.h>
#else
#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#endif

/* ================================================================== */
/*  Internal helpers                                                   */
/* ================================================================== */

static bool _valid_name(const char *name)
{
    if (!name) return false;
    if (name[0] == '/') {
        if (strlen(name) == 1) return false;
        for (const char *p = name + 1; *p; p++) {
            if (*p == '/') return false;
        }
    }
    return strlen(name) <= NEXUSMQ_SHM_NAME_MAX;
}

#if defined(_WIN32) || defined(_WIN64)
static void win_format_shm_name(char *dest, size_t dest_len, const char *src) {
    const char *clean = (src && src[0] == '/') ? src + 1 : (src ? src : "nexusmq_shm");
    snprintf(dest, dest_len, "Local\\%s", clean);
}
#endif

/* ================================================================== */
/*  Public API                                                         */
/* ================================================================== */

NmqStatus shm_segment_create(ShmSegment *seg, const char *name, size_t size)
{
    assert(seg != NULL);
    if (!seg)           return NMQ_ERR_INVAL;
    if (!_valid_name(name)) {
        LOG_ERROR("Invalid shm name: '%s'", name ? name : "(null)");
        return NMQ_ERR_INVAL;
    }
    if (size == 0) {
        LOG_ERROR("shm_segment_create: size must be > 0");
        return NMQ_ERR_INVAL;
    }

    memset(seg, 0, sizeof(*seg));
    strncpy(seg->name, name, NEXUSMQ_SHM_NAME_MAX);
    seg->name[NEXUSMQ_SHM_NAME_MAX] = '\0';

#if defined(_WIN32) || defined(_WIN64)
    char win_name[256];
    win_format_shm_name(win_name, sizeof(win_name), name);

    HANDLE hMap = CreateFileMappingA(INVALID_HANDLE_VALUE, NULL, PAGE_READWRITE, 0, (DWORD)size, win_name);
    if (!hMap) {
        LOG_ERROR("CreateFileMappingA('%s') failed: %lu", win_name, GetLastError());
        return NMQ_ERR_IO;
    }

    void *addr = MapViewOfFile(hMap, FILE_MAP_ALL_ACCESS, 0, 0, size);
    if (!addr) {
        LOG_ERROR("MapViewOfFile('%s') failed: %lu", win_name, GetLastError());
        CloseHandle(hMap);
        return NMQ_ERR_NOMEM;
    }

    memset(addr, 0, size);
    seg->addr     = addr;
    seg->size     = size;
    seg->is_owner = true;
    seg->hMap     = (void *)hMap;
    seg->fd       = 1;

    LOG_INFO("Created Windows shm segment '%s' (%s): %zu bytes at %p", name, win_name, size, seg->addr);
    return NMQ_OK;
#else
    seg->fd = shm_open(name, O_CREAT | O_EXCL | O_RDWR, 0600);
    if (seg->fd < 0) {
        int err = errno;
        if (err == EEXIST) {
            LOG_WARN("shm segment '%s' already exists", name);
            return NMQ_ERR_EXIST;
        }
        LOG_ERROR("shm_open('%s') failed: %s", name, strerror(err));
        return NMQ_ERR_IO;
    }

    if (ftruncate(seg->fd, (off_t)size) != 0) {
        int err = errno;
        LOG_ERROR("ftruncate(%s, %zu) failed: %s", name, size, strerror(err));
        close(seg->fd);
        shm_unlink(name);
        return NMQ_ERR_IO;
    }

    seg->addr = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, seg->fd, 0);
    if (seg->addr == MAP_FAILED) {
        int err = errno;
        LOG_ERROR("mmap('%s', %zu) failed: %s", name, size, strerror(err));
        close(seg->fd);
        shm_unlink(name);
        seg->addr = NULL;
        return NMQ_ERR_NOMEM;
    }

    seg->size     = size;
    seg->is_owner = true;

    LOG_INFO("Created shm segment '%s': %zu bytes at %p", name, size, seg->addr);
    return NMQ_OK;
#endif
}

NmqStatus shm_segment_attach(ShmSegment *seg, const char *name, size_t size)
{
    assert(seg != NULL);
    if (!seg)               return NMQ_ERR_INVAL;
    if (!_valid_name(name)) return NMQ_ERR_INVAL;
    if (size == 0)          return NMQ_ERR_INVAL;

    memset(seg, 0, sizeof(*seg));
    strncpy(seg->name, name, NEXUSMQ_SHM_NAME_MAX);
    seg->name[NEXUSMQ_SHM_NAME_MAX] = '\0';

#if defined(_WIN32) || defined(_WIN64)
    char win_name[256];
    win_format_shm_name(win_name, sizeof(win_name), name);

    HANDLE hMap = OpenFileMappingA(FILE_MAP_ALL_ACCESS, FALSE, win_name);
    if (!hMap) {
        LOG_WARN("Windows shm segment '%s' does not exist (broker offline)", win_name);
        return NMQ_ERR_NOENT;
    }

    void *addr = MapViewOfFile(hMap, FILE_MAP_ALL_ACCESS, 0, 0, size);
    if (!addr) {
        LOG_ERROR("MapViewOfFile('%s') failed: %lu", win_name, GetLastError());
        CloseHandle(hMap);
        return NMQ_ERR_NOMEM;
    }

    seg->addr     = addr;
    seg->size     = size;
    seg->is_owner = false;
    seg->hMap     = (void *)hMap;
    seg->fd       = 1;

    LOG_INFO("Attached to Windows shm segment '%s' (%s): %zu bytes at %p", name, win_name, size, seg->addr);
    return NMQ_OK;
#else
    seg->fd = shm_open(name, O_RDWR, 0);
    if (seg->fd < 0) {
        int err = errno;
        if (err == ENOENT) {
            LOG_WARN("shm segment '%s' does not exist", name);
            return NMQ_ERR_NOENT;
        }
        LOG_ERROR("shm_open('%s') failed: %s", name, strerror(err));
        return NMQ_ERR_IO;
    }

    struct stat st;
    if (fstat(seg->fd, &st) != 0) {
        int err = errno;
        LOG_ERROR("fstat('%s') failed: %s", name, strerror(err));
        close(seg->fd);
        return NMQ_ERR_IO;
    }
    if ((size_t)st.st_size < size) {
        LOG_ERROR("shm '%s' too small: %lld < %zu", name, (long long)st.st_size, size);
        close(seg->fd);
        return NMQ_ERR_INVAL;
    }

    seg->addr = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, seg->fd, 0);
    if (seg->addr == MAP_FAILED) {
        int err = errno;
        LOG_ERROR("mmap('%s', %zu) failed: %s", name, size, strerror(err));
        close(seg->fd);
        seg->addr = NULL;
        return NMQ_ERR_NOMEM;
    }

    seg->size     = size;
    seg->is_owner = false;

    LOG_INFO("Attached to shm segment '%s': %zu bytes at %p", name, size, seg->addr);
    return NMQ_OK;
#endif
}

NmqStatus shm_segment_detach(ShmSegment *seg)
{
    assert(seg != NULL);
    if (!seg) return NMQ_ERR_INVAL;

#if defined(_WIN32) || defined(_WIN64)
    if (seg->addr) {
        UnmapViewOfFile(seg->addr);
        seg->addr = NULL;
    }
    if (seg->hMap) {
        CloseHandle((HANDLE)seg->hMap);
        seg->hMap = NULL;
    }
    seg->fd = -1;
    LOG_INFO("Detached from Windows shm segment '%s'", seg->name);
    return NMQ_OK;
#else
    if (seg->addr && seg->addr != MAP_FAILED) {
        if (munmap(seg->addr, seg->size) != 0) {
            int err = errno;
            LOG_ERROR("munmap('%s') failed: %s", seg->name, strerror(err));
            return NMQ_ERR_IO;
        }
        seg->addr = NULL;
    }

    if (seg->fd >= 0) {
        close(seg->fd);
        seg->fd = -1;
    }

    LOG_INFO("Detached from shm segment '%s'", seg->name);
    return NMQ_OK;
#endif
}

NmqStatus shm_segment_destroy(ShmSegment *seg)
{
    assert(seg != NULL);
    if (!seg) return NMQ_ERR_INVAL;

    NmqStatus st = shm_segment_detach(seg);
    if (st != NMQ_OK) return st;

#if defined(_WIN32) || defined(_WIN64)
    LOG_INFO("Destroyed Windows shm segment handle '%s'", seg->name);
    return NMQ_OK;
#else
    if (shm_unlink(seg->name) != 0) {
        int err = errno;
        if (err == ENOENT) {
            LOG_WARN("shm_unlink('%s'): already removed", seg->name);
            return NMQ_OK;
        }
        LOG_ERROR("shm_unlink('%s') failed: %s", seg->name, strerror(err));
        return NMQ_ERR_IO;
    }

    LOG_INFO("Destroyed shm segment '%s'", seg->name);
    return NMQ_OK;
#endif
}

NmqStatus shm_segment_resize(ShmSegment *seg, size_t new_size)
{
    assert(seg != NULL);
    if (!seg)           return NMQ_ERR_INVAL;
    if (new_size == 0)  return NMQ_ERR_INVAL;
    if (!seg->is_owner) {
        LOG_ERROR("Cannot resize: not the owner of '%s'", seg->name);
        return NMQ_ERR_PERM;
    }

#if defined(_WIN32) || defined(_WIN64)
    if (seg->size == new_size) return NMQ_OK;
    shm_segment_detach(seg);
    return shm_segment_create(seg, seg->name, new_size);
#elif defined(__linux__)
    void *new_addr = mremap(seg->addr, seg->size, new_size, MREMAP_MAYMOVE);
    if (new_addr == MAP_FAILED) {
        int err = errno;
        LOG_ERROR("mremap('%s', %zu->%zu) failed: %s", seg->name, seg->size, new_size, strerror(err));
        return NMQ_ERR_NOMEM;
    }
    seg->addr = new_addr;
    seg->size = new_size;
    return NMQ_OK;
#else
    if (munmap(seg->addr, seg->size) != 0) {
        return NMQ_ERR_IO;
    }
    seg->addr = mmap(NULL, new_size, PROT_READ | PROT_WRITE, MAP_SHARED, seg->fd, 0);
    if (seg->addr == MAP_FAILED) {
        seg->addr = NULL;
        return NMQ_ERR_NOMEM;
    }
    seg->size = new_size;
    return NMQ_OK;
#endif
}
