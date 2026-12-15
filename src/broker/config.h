/**
 * NexusMQ - Configuration Management
 *
 * INI-style configuration parser with section support, type-safe
 * accessors, default values, validation, and hot-reload (SIGHUP).
 *
 * Copyright (c) 2024 NexusMQ Contributors
 * Licensed under the MIT License.
 */

#pragma once

#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ─── Types ──────────────────────────────────────────────────────────────── */

typedef struct NmqConfig NmqConfig;

/* ─── Configuration Sections ─────────────────────────────────────────────── */

/*
 * The configuration file uses INI-style syntax:
 *
 *   [server]
 *   bind_address = 0.0.0.0
 *   port = 7654
 *
 *   [queue]
 *   max_queue_size = 8192
 *
 * Supported sections: server, queue, persistence, cluster, auth, logging, monitoring
 */

/* ─── API Functions ──────────────────────────────────────────────────────── */

/**
 * Load configuration from an INI file.
 *
 * Missing values are filled with built-in defaults.
 *
 * @param filepath  Path to the .conf file. Pass NULL to use defaults only.
 * @return  Configuration handle, or NULL on parse error.
 */
NmqConfig *config_load(const char *filepath);

/**
 * Reload configuration from the same file that was originally loaded.
 *
 * Values that are not present in the new file revert to their defaults.
 * This is designed to be called from a SIGHUP handler (signal-safe setup:
 * the handler sets a flag, the main loop calls config_reload).
 *
 * @param cfg  Configuration handle.
 * @return  0 on success, -1 on error (old config is preserved).
 */
int config_reload(NmqConfig *cfg);

/**
 * Get a string value.
 *
 * @param cfg          Config handle.
 * @param section      Section name (e.g., "server").
 * @param key          Key name (e.g., "bind_address").
 * @param default_val  Value returned if the key is not found.
 * @return  The string value (do NOT free; owned by cfg).
 */
const char *config_get_string(const NmqConfig *cfg, const char *section,
                              const char *key, const char *default_val);

/**
 * Get an integer value.
 *
 * @param cfg          Config handle.
 * @param section      Section name.
 * @param key          Key name.
 * @param default_val  Value returned if the key is not found or not numeric.
 * @return  Integer value.
 */
int config_get_int(const NmqConfig *cfg, const char *section,
                   const char *key, int default_val);

/**
 * Get a boolean value.
 *
 * Recognizes: true/false, yes/no, 1/0, on/off (case-insensitive).
 *
 * @param cfg          Config handle.
 * @param section      Section name.
 * @param key          Key name.
 * @param default_val  Value returned if the key is not found.
 * @return  Boolean value.
 */
bool config_get_bool(const NmqConfig *cfg, const char *section,
                     const char *key, bool default_val);

/**
 * Get a 64-bit integer value (useful for sizes in bytes).
 *
 * Supports suffixes: K/KB (1024), M/MB, G/GB.
 *
 * @param cfg          Config handle.
 * @param section      Section name.
 * @param key          Key name.
 * @param default_val  Value returned if the key is not found.
 * @return  64-bit integer value.
 */
int64_t config_get_int64(const NmqConfig *cfg, const char *section,
                         const char *key, int64_t default_val);

/**
 * Dump all loaded configuration to a file (or stdout if fp is NULL).
 *
 * @param cfg  Config handle.
 * @param fp   Output file pointer (NULL = stdout).
 */
void config_dump(const NmqConfig *cfg, void *fp);

/**
 * Get the path of the loaded configuration file.
 *
 * @return  File path, or NULL if loaded from defaults only.
 */
const char *config_get_filepath(const NmqConfig *cfg);

/**
 * Destroy the configuration and free all memory.
 */
void config_destroy(NmqConfig *cfg);

#ifdef __cplusplus
}
#endif
