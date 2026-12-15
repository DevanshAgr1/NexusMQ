/**
 * NexusMQ - Structured Logging System Implementation
 *
 * Thread-safe logging with file rotation and colored terminal output.
 * Uses a mutex for file I/O serialization and atomic level reads.
 *
 * Copyright (c) 2024 NexusMQ Contributors
 * Licensed under the MIT License.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "logging.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <time.h>
#include <errno.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/types.h>
#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#else
#include <sys/syscall.h>
#endif
#include <sys/stat.h>

/* ─── ANSI Color Codes ───────────────────────────────────────────────────── */

#define COLOR_RESET   "\033[0m"
#define COLOR_TRACE   "\033[90m"       /* Dark gray */
#define COLOR_DEBUG   "\033[36m"       /* Cyan */
#define COLOR_INFO    "\033[32m"       /* Green */
#define COLOR_WARN    "\033[33m"       /* Yellow */
#define COLOR_ERROR   "\033[31m"       /* Red */
#define COLOR_FATAL   "\033[1;31m"     /* Bold Red */

static const char *level_colors[LOG_LEVEL_COUNT] = {
    COLOR_TRACE, COLOR_DEBUG, COLOR_INFO,
    COLOR_WARN, COLOR_ERROR, COLOR_FATAL
};

static const char *level_strings[LOG_LEVEL_COUNT] = {
    "TRACE", "DEBUG", "INFO ", "WARN ", "ERROR", "FATAL"
};

/* ─── Global Logger State ────────────────────────────────────────────────── */

typedef struct {
    FILE            *fp;                /* Log file handle (NULL if stdout only) */
    char             filepath[512];     /* Path to current log file */
    _Atomic LogLevel min_level;         /* Current minimum log level */
    size_t           max_file_size;     /* Max bytes before rotation */
    int              max_rotated_files; /* Number of rotated files to keep */
    bool             color_output;      /* Use ANSI colors on terminal */
    bool             log_to_stdout;     /* Echo to stdout */
    bool             initialized;       /* Guard against double init */
    pthread_mutex_t  lock;              /* Serializes file writes */
    size_t           current_size;      /* Current log file size in bytes */
} Logger;

static Logger g_logger = {
    .fp              = NULL,
    .min_level       = LOG_DEFAULT_LEVEL,
    .max_file_size   = LOG_DEFAULT_MAX_FILE_SIZE,
    .max_rotated_files = LOG_DEFAULT_MAX_ROTATED,
    .color_output    = true,
    .log_to_stdout   = true,
    .initialized     = false,
    .current_size    = 0
};

/* ─── Helpers ────────────────────────────────────────────────────────────── */

/**
 * Get the current thread ID (Linux-specific via syscall).
 */
static inline long get_thread_id(void)
{
#if defined(_WIN32) || defined(_WIN64)
    return (long)GetCurrentThreadId();
#elif defined(SYS_gettid)
    return syscall(SYS_gettid);
#else
    return (long)pthread_self();
#endif
}

/**
 * Format a timestamp into buf: "2024-01-15 14:30:05.123"
 */
static void format_timestamp(char *buf, size_t len)
{
    struct timespec ts;
    struct tm       tm_info;

    clock_gettime(CLOCK_REALTIME, &ts);
    localtime_r(&ts.tv_sec, &tm_info);

    int n = snprintf(buf, len, "%04d-%02d-%02d %02d:%02d:%02d.%03ld",
                     tm_info.tm_year + 1900, tm_info.tm_mon + 1,
                     tm_info.tm_mday, tm_info.tm_hour,
                     tm_info.tm_min, tm_info.tm_sec,
                     ts.tv_nsec / 1000000);
    (void)n;
}

/**
 * Get the size of an open file.
 */
static size_t file_size(FILE *fp)
{
    if (!fp) return 0;
    struct stat st;
    if (fstat(fileno(fp), &st) == 0)
        return (size_t)st.st_size;
    return 0;
}

/* ─── Log Rotation ───────────────────────────────────────────────────────── */

/**
 * Rotate log files: logfile -> logfile.1 -> logfile.2 -> ... -> logfile.N
 * Caller must hold g_logger.lock.
 */
static int rotate_locked(void)
{
    if (!g_logger.fp || g_logger.filepath[0] == '\0')
        return -1;

    /* Close the current file */
    fclose(g_logger.fp);
    g_logger.fp = NULL;

    /* Shift existing rotated files: .4 -> .5, .3 -> .4, etc. */
    char old_path[600], new_path[600];
    for (int i = g_logger.max_rotated_files; i >= 1; i--) {
        snprintf(old_path, sizeof(old_path), "%s.%d", g_logger.filepath, i);
        if (i == g_logger.max_rotated_files) {
            /* Remove the oldest rotated file */
            unlink(old_path);
        } else {
            snprintf(new_path, sizeof(new_path), "%s.%d", g_logger.filepath, i + 1);
            rename(old_path, new_path);
        }
    }

    /* Current file becomes .1 */
    snprintf(new_path, sizeof(new_path), "%s.1", g_logger.filepath);
    rename(g_logger.filepath, new_path);

    /* Open a fresh log file */
    g_logger.fp = fopen(g_logger.filepath, "a");
    if (!g_logger.fp)
        return -1;

    g_logger.current_size = 0;
    return 0;
}

/* ─── Public API ─────────────────────────────────────────────────────────── */

int log_init(const LogConfig *config)
{
    if (g_logger.initialized) {
        fprintf(stderr, "log_init: already initialized\n");
        return -1;
    }

    pthread_mutex_init(&g_logger.lock, NULL);

    if (config) {
        g_logger.min_level         = config->min_level;
        g_logger.max_file_size     = config->max_file_size > 0
                                       ? config->max_file_size
                                       : LOG_DEFAULT_MAX_FILE_SIZE;
        g_logger.max_rotated_files = config->max_rotated_files > 0
                                       ? config->max_rotated_files
                                       : LOG_DEFAULT_MAX_ROTATED;
        g_logger.color_output      = config->color_output;
        g_logger.log_to_stdout     = config->log_to_stdout;

        if (config->log_file) {
            strncpy(g_logger.filepath, config->log_file, sizeof(g_logger.filepath) - 1);
            g_logger.filepath[sizeof(g_logger.filepath) - 1] = '\0';

            g_logger.fp = fopen(g_logger.filepath, "a");
            if (!g_logger.fp) {
                fprintf(stderr, "log_init: cannot open log file '%s': %s\n",
                        g_logger.filepath, strerror(errno));
                return -1;
            }
            g_logger.current_size = file_size(g_logger.fp);
        }
    } else {
        /* Default: stdout only, INFO level, colors on */
        g_logger.min_level    = LOG_DEFAULT_LEVEL;
        g_logger.color_output = true;
        g_logger.log_to_stdout = true;
    }

    g_logger.initialized = true;
    return 0;
}

void log_set_level(LogLevel level)
{
    if (level >= 0 && level < LOG_LEVEL_COUNT) {
        atomic_store(&g_logger.min_level, level);
    }
}

LogLevel log_get_level(void)
{
    return atomic_load(&g_logger.min_level);
}

const char *log_level_str(LogLevel level)
{
    if (level >= 0 && level < LOG_LEVEL_COUNT)
        return level_strings[level];
    return "?????";
}

void log_write(LogLevel level, const char *module, const char *file,
               int line, const char *fmt, ...)
{
    /* Fast path: skip if below threshold */
    if (level < atomic_load(&g_logger.min_level))
        return;

    /* Format the user message */
    char msg_buf[4096];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(msg_buf, sizeof(msg_buf), fmt, ap);
    va_end(ap);

    /* Timestamp */
    char ts_buf[64];
    format_timestamp(ts_buf, sizeof(ts_buf));

    /* Thread ID */
    long tid = get_thread_id();

    /* Module defaults to "GENERAL" */
    if (!module) module = "GENERAL";

    /* Extract basename from file path */
    const char *basename = file ? strrchr(file, '/') : NULL;
    basename = basename ? basename + 1 : (file ? file : "unknown");

    /* Construct the full log line */
    char line_buf[4608];
    int len = snprintf(line_buf, sizeof(line_buf),
                       "[%s] [%s] [%ld] [%-8s] %s (%s:%d)\n",
                       ts_buf, level_strings[level], tid, module,
                       msg_buf, basename, line);

    /* Serialize writes */
    pthread_mutex_lock(&g_logger.lock);

    /* Write to file */
    if (g_logger.fp) {
        fwrite(line_buf, 1, (size_t)len, g_logger.fp);
        fflush(g_logger.fp);
        g_logger.current_size += (size_t)len;

        /* Check if rotation is needed */
        if (g_logger.current_size >= g_logger.max_file_size) {
            rotate_locked();
        }
    }

    /* Write to stdout with optional colors */
    if (g_logger.log_to_stdout) {
        if (g_logger.color_output && isatty(STDOUT_FILENO)) {
            fprintf(stdout, "%s[%s] [%s] [%ld] [%-8s] %s%s (%s:%d)\n",
                    level_colors[level], ts_buf, level_strings[level],
                    tid, module, msg_buf, COLOR_RESET, basename, line);
        } else {
            fwrite(line_buf, 1, (size_t)len, stdout);
        }
        fflush(stdout);
    }

    pthread_mutex_unlock(&g_logger.lock);

    /* FATAL: abort after logging */
    if (level == LOG_LEVEL_FATAL) {
        abort();
    }
}

int log_rotate(void)
{
    int rc;
    pthread_mutex_lock(&g_logger.lock);
    rc = rotate_locked();
    pthread_mutex_unlock(&g_logger.lock);
    return rc;
}

void log_close(void)
{
    if (!g_logger.initialized)
        return;

    pthread_mutex_lock(&g_logger.lock);

    if (g_logger.fp) {
        fflush(g_logger.fp);
        fclose(g_logger.fp);
        g_logger.fp = NULL;
    }

    g_logger.initialized = false;
    pthread_mutex_unlock(&g_logger.lock);

    pthread_mutex_destroy(&g_logger.lock);
}
