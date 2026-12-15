/**
 * NexusMQ - Configuration Management Implementation
 *
 * INI-style parser storing key-value pairs in a flat hash table with
 * "section.key" composite keys. Supports hot-reload, type conversion,
 * and human-readable size suffixes.
 *
 * Copyright (c) 2024 NexusMQ Contributors
 * Licensed under the MIT License.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "config.h"
#include "../utils/hash_table.h"
#include "../utils/logging.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <assert.h>

#define CONFIG_MODULE "CONFIG"
#define MAX_LINE_LEN  1024
#define MAX_KEY_LEN   256

/* ─── Config Structure ───────────────────────────────────────────────────── */

struct NmqConfig {
    HashTable *entries;         /* "section.key" -> heap-allocated value string */
    char       filepath[512];   /* Path to the config file */
};

/* ─── Helpers ────────────────────────────────────────────────────────────── */

/**
 * Trim leading and trailing whitespace in-place. Returns pointer
 * into the original buffer (no allocation).
 */
static char *trim(char *s)
{
    while (isspace((unsigned char)*s)) s++;
    if (*s == '\0') return s;

    char *end = s + strlen(s) - 1;
    while (end > s && isspace((unsigned char)*end)) end--;
    *(end + 1) = '\0';
    return s;
}

/**
 * Build composite key "section.key" into buf.
 */
static void make_key(char *buf, size_t bufsz, const char *section, const char *key)
{
    snprintf(buf, bufsz, "%s.%s", section, key);
}

/* ─── Set Defaults ───────────────────────────────────────────────────────── */

static void set_defaults(NmqConfig *cfg)
{
    /* [server] */
    ht_insert(cfg->entries, "server.bind_address", strdup("0.0.0.0"));
    ht_insert(cfg->entries, "server.port",         strdup("7654"));
    ht_insert(cfg->entries, "server.unix_socket",   strdup("/tmp/nexusmq.sock"));
    ht_insert(cfg->entries, "server.max_connections", strdup("1024"));
    ht_insert(cfg->entries, "server.admin_port",   strdup("7655"));
    ht_insert(cfg->entries, "server.worker_threads", strdup("8"));

    /* [queue] */
    ht_insert(cfg->entries, "queue.max_queue_size",  strdup("8192"));
    ht_insert(cfg->entries, "queue.default_ttl",     strdup("3600"));
    ht_insert(cfg->entries, "queue.max_message_size", strdup("4096"));
    ht_insert(cfg->entries, "queue.enable_priority",  strdup("true"));
    ht_insert(cfg->entries, "queue.aging_threshold",  strdup("30"));

    /* [persistence] */
    ht_insert(cfg->entries, "persistence.enabled",     strdup("true"));
    ht_insert(cfg->entries, "persistence.wal_dir",     strdup("/var/lib/nexusmq/wal"));
    ht_insert(cfg->entries, "persistence.wal_segment_size", strdup("67108864"));
    ht_insert(cfg->entries, "persistence.sync_mode",   strdup("fsync"));
    ht_insert(cfg->entries, "persistence.checkpoint_interval", strdup("300"));

    /* [cluster] */
    ht_insert(cfg->entries, "cluster.enabled",   strdup("false"));
    ht_insert(cfg->entries, "cluster.node_id",   strdup("node-1"));
    ht_insert(cfg->entries, "cluster.peers",     strdup(""));
    ht_insert(cfg->entries, "cluster.gossip_port", strdup("7660"));

    /* [auth] */
    ht_insert(cfg->entries, "auth.enabled",      strdup("false"));
    ht_insert(cfg->entries, "auth.acl_file",     strdup("/etc/nexusmq/acl.conf"));
    ht_insert(cfg->entries, "auth.password_file", strdup("/etc/nexusmq/passwd"));

    /* [logging] */
    ht_insert(cfg->entries, "logging.level",     strdup("info"));
    ht_insert(cfg->entries, "logging.file",      strdup("/var/log/nexusmq/nexusmq.log"));
    ht_insert(cfg->entries, "logging.max_size",  strdup("10485760"));
    ht_insert(cfg->entries, "logging.color",     strdup("true"));

    /* [monitoring] */
    ht_insert(cfg->entries, "monitoring.enabled",    strdup("true"));
    ht_insert(cfg->entries, "monitoring.http_port",  strdup("7656"));
    ht_insert(cfg->entries, "monitoring.interval",   strdup("5"));
}

/* ─── Parse File ─────────────────────────────────────────────────────────── */

static int parse_file(NmqConfig *cfg, const char *filepath)
{
    FILE *fp = fopen(filepath, "r");
    if (!fp) {
        LOG_ERROR(CONFIG_MODULE, "Cannot open config file '%s': %s",
                  filepath, strerror(errno));
        return -1;
    }

    char line[MAX_LINE_LEN];
    char current_section[128] = "global";
    int  lineno = 0;

    while (fgets(line, sizeof(line), fp)) {
        lineno++;

        char *s = trim(line);

        /* Skip empty lines and comments */
        if (*s == '\0' || *s == '#' || *s == ';')
            continue;

        /* Section header: [section_name] */
        if (*s == '[') {
            char *end = strchr(s, ']');
            if (!end) {
                LOG_WARN(CONFIG_MODULE, "%s:%d: malformed section header", filepath, lineno);
                continue;
            }
            *end = '\0';
            strncpy(current_section, s + 1, sizeof(current_section) - 1);
            current_section[sizeof(current_section) - 1] = '\0';
            continue;
        }

        /* Key = Value */
        char *eq = strchr(s, '=');
        if (!eq) {
            LOG_WARN(CONFIG_MODULE, "%s:%d: missing '=' in line", filepath, lineno);
            continue;
        }

        *eq = '\0';
        char *key   = trim(s);
        char *value = trim(eq + 1);

        /* Remove inline comments */
        char *comment = strchr(value, '#');
        if (comment && (comment == value || *(comment - 1) == ' ')) {
            *comment = '\0';
            value = trim(value);
        }

        /* Remove surrounding quotes */
        size_t vlen = strlen(value);
        if (vlen >= 2 &&
            ((value[0] == '"'  && value[vlen-1] == '"') ||
             (value[0] == '\'' && value[vlen-1] == '\'')))
        {
            value[vlen-1] = '\0';
            value++;
        }

        /* Store as "section.key" -> value */
        char composite[MAX_KEY_LEN];
        make_key(composite, sizeof(composite), current_section, key);

        char *val_copy = strdup(value);
        if (!val_copy) {
            fclose(fp);
            return -1;
        }

        ht_insert(cfg->entries, composite, val_copy);
    }

    fclose(fp);
    LOG_INFO(CONFIG_MODULE, "Loaded configuration from '%s' (%d lines)", filepath, lineno);
    return 0;
}

/* ─── Public API ─────────────────────────────────────────────────────────── */

NmqConfig *config_load(const char *filepath)
{
    NmqConfig *cfg = calloc(1, sizeof(NmqConfig));
    if (!cfg) return NULL;

    /* Use free() as the value destructor since all values are strdup'd */
    cfg->entries = ht_create(128, free);
    if (!cfg->entries) {
        free(cfg);
        return NULL;
    }

    /* Apply defaults first */
    set_defaults(cfg);

    /* Parse file on top of defaults (overrides) */
    if (filepath) {
        strncpy(cfg->filepath, filepath, sizeof(cfg->filepath) - 1);
        cfg->filepath[sizeof(cfg->filepath) - 1] = '\0';

        if (parse_file(cfg, filepath) != 0) {
            /* On parse error, we still return config with defaults */
            LOG_WARN(CONFIG_MODULE, "Using default configuration values");
        }
    }

    return cfg;
}

int config_reload(NmqConfig *cfg)
{
    if (!cfg || cfg->filepath[0] == '\0') {
        LOG_WARN(CONFIG_MODULE, "No config file to reload");
        return -1;
    }

    LOG_INFO(CONFIG_MODULE, "Reloading configuration from '%s'", cfg->filepath);

    /* Create a new config and parse */
    NmqConfig *new_cfg = config_load(cfg->filepath);
    if (!new_cfg)
        return -1;

    /* Swap the hash tables */
    HashTable *old = cfg->entries;
    cfg->entries = new_cfg->entries;
    new_cfg->entries = old;

    config_destroy(new_cfg);

    LOG_INFO(CONFIG_MODULE, "Configuration reloaded successfully");
    return 0;
}

const char *config_get_string(const NmqConfig *cfg, const char *section,
                              const char *key, const char *default_val)
{
    if (!cfg || !section || !key) return default_val;

    char composite[MAX_KEY_LEN];
    make_key(composite, sizeof(composite), section, key);

    const char *val = (const char *)ht_get(cfg->entries, composite);
    return val ? val : default_val;
}

int config_get_int(const NmqConfig *cfg, const char *section,
                   const char *key, int default_val)
{
    const char *val = config_get_string(cfg, section, key, NULL);
    if (!val) return default_val;

    char *endptr;
    long result = strtol(val, &endptr, 10);
    if (*endptr != '\0' && !isspace((unsigned char)*endptr)) {
        LOG_WARN(CONFIG_MODULE, "Invalid integer for %s.%s: '%s'", section, key, val);
        return default_val;
    }
    return (int)result;
}

bool config_get_bool(const NmqConfig *cfg, const char *section,
                     const char *key, bool default_val)
{
    const char *val = config_get_string(cfg, section, key, NULL);
    if (!val) return default_val;

    if (strcasecmp(val, "true") == 0 || strcasecmp(val, "yes") == 0 ||
        strcasecmp(val, "on") == 0   || strcmp(val, "1") == 0)
        return true;

    if (strcasecmp(val, "false") == 0 || strcasecmp(val, "no") == 0 ||
        strcasecmp(val, "off") == 0   || strcmp(val, "0") == 0)
        return false;

    LOG_WARN(CONFIG_MODULE, "Invalid boolean for %s.%s: '%s'", section, key, val);
    return default_val;
}

int64_t config_get_int64(const NmqConfig *cfg, const char *section,
                         const char *key, int64_t default_val)
{
    const char *val = config_get_string(cfg, section, key, NULL);
    if (!val) return default_val;

    char *endptr;
    int64_t result = strtoll(val, &endptr, 10);

    /* Handle size suffixes */
    if (*endptr != '\0') {
        char suffix = toupper((unsigned char)*endptr);
        if (suffix == 'K') result *= 1024LL;
        else if (suffix == 'M') result *= 1024LL * 1024;
        else if (suffix == 'G') result *= 1024LL * 1024 * 1024;
    }

    return result;
}

void config_dump(const NmqConfig *cfg, void *fp_void)
{
    FILE *fp = fp_void ? (FILE *)fp_void : stdout;
    if (!cfg) return;

    fprintf(fp, "# NexusMQ Configuration Dump\n");
    fprintf(fp, "# Source: %s\n\n",
            cfg->filepath[0] ? cfg->filepath : "(defaults)");

    /* Iterate and print all entries */
    HashTableIterator iter;
    ht_iterator_init((HashTable *)cfg->entries, &iter);

    const char *key;
    void *value;
    while (ht_iterator_next(&iter, &key, &value)) {
        fprintf(fp, "%s = %s\n", key, (const char *)value);
    }

    fflush(fp);
}

const char *config_get_filepath(const NmqConfig *cfg)
{
    if (!cfg || cfg->filepath[0] == '\0') return NULL;
    return cfg->filepath;
}

void config_destroy(NmqConfig *cfg)
{
    if (!cfg) return;
    ht_destroy(cfg->entries);
    free(cfg);
}
