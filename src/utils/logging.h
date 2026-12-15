/**
 * NexusMQ - Structured Logging System
 * 
 * Thread-safe logging with file rotation, colored terminal output,
 * and structured format: [TIMESTAMP] [LEVEL] [THREAD-ID] [MODULE] message
 *
 * Copyright (c) 2024 NexusMQ Contributors
 * Licensed under the MIT License.
 */

#pragma once

#include <stdio.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ─── Log Levels ─────────────────────────────────────────────────────────── */

typedef enum {
    LOG_LEVEL_TRACE = 0,
    LOG_LEVEL_DEBUG = 1,
    LOG_LEVEL_INFO  = 2,
    LOG_LEVEL_WARN  = 3,
    LOG_LEVEL_ERROR = 4,
    LOG_LEVEL_FATAL = 5,
    LOG_LEVEL_COUNT
} LogLevel;

/* ─── Log Configuration ──────────────────────────────────────────────────── */

typedef struct {
    const char  *log_file;          /* Path to log file (NULL for stdout only) */
    LogLevel     min_level;         /* Minimum level to log */
    size_t       max_file_size;     /* Max file size before rotation (bytes), default 10MB */
    int          max_rotated_files; /* Number of rotated files to keep, default 5 */
    bool         color_output;      /* Enable ANSI colors on terminal */
    bool         log_to_stdout;     /* Also log to stdout */
} LogConfig;

/* ─── Default Configuration ──────────────────────────────────────────────── */

#define LOG_DEFAULT_MAX_FILE_SIZE   (10 * 1024 * 1024)  /* 10 MB */
#define LOG_DEFAULT_MAX_ROTATED     5
#define LOG_DEFAULT_LEVEL           LOG_LEVEL_INFO

/* ─── API Functions ──────────────────────────────────────────────────────── */

/**
 * Initialize the logging system.
 *
 * @param config  Pointer to log configuration. Pass NULL for defaults
 *                (INFO level, stdout only, colors enabled).
 * @return  0 on success, -1 on failure (errno set).
 */
int log_init(const LogConfig *config);

/**
 * Set the minimum log level at runtime (thread-safe).
 *
 * @param level  New minimum log level.
 */
void log_set_level(LogLevel level);

/**
 * Get the current minimum log level.
 */
LogLevel log_get_level(void);

/**
 * Write a log entry (thread-safe).
 *
 * @param level   Log level for this message.
 * @param module  Module/component name (e.g., "BROKER", "CLIENT").
 * @param file    Source file name (__FILE__).
 * @param line    Source line number (__LINE__).
 * @param fmt     printf-style format string.
 * @param ...     Format arguments.
 */
void log_write(LogLevel level, const char *module, const char *file,
               int line, const char *fmt, ...)
    __attribute__((format(printf, 5, 6)));

/**
 * Force a log file rotation now.
 *
 * @return  0 on success, -1 on failure.
 */
int log_rotate(void);

/**
 * Close the logging system, flushing and closing all file handles.
 */
void log_close(void);

/**
 * Get the string representation of a log level.
 */
const char *log_level_str(LogLevel level);

/* ─── Convenience Macros ─────────────────────────────────────────────────── */

#define LOG_TRACE(module, fmt, ...) \
    log_write(LOG_LEVEL_TRACE, module, __FILE__, __LINE__, fmt, ##__VA_ARGS__)

#define LOG_DEBUG(module, fmt, ...) \
    log_write(LOG_LEVEL_DEBUG, module, __FILE__, __LINE__, fmt, ##__VA_ARGS__)

#define LOG_INFO(module, fmt, ...) \
    log_write(LOG_LEVEL_INFO, module, __FILE__, __LINE__, fmt, ##__VA_ARGS__)

#define LOG_WARN(module, fmt, ...) \
    log_write(LOG_LEVEL_WARN, module, __FILE__, __LINE__, fmt, ##__VA_ARGS__)

#define LOG_ERROR(module, fmt, ...) \
    log_write(LOG_LEVEL_ERROR, module, __FILE__, __LINE__, fmt, ##__VA_ARGS__)

#define LOG_FATAL(module, fmt, ...) \
    log_write(LOG_LEVEL_FATAL, module, __FILE__, __LINE__, fmt, ##__VA_ARGS__)

#ifdef __cplusplus
}
#endif
