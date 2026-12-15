/**
 * NexusMQ - Generic Hash Table Implementation (Robin Hood Hashing)
 *
 * Robin Hood hashing is an open-addressing scheme where, during insertion,
 * an element that has probed further from its ideal bucket "steals" the
 * slot from one that is closer. This equalizes probe distances and yields
 * excellent cache behaviour.
 *
 * Key design decisions:
 *   - Power-of-2 capacity for fast modular arithmetic via bitmask.
 *   - Load factor threshold of 0.75 triggers a 2x resize.
 *   - Backward-shift deletion instead of tombstones, keeping lookup fast.
 *   - Keys are heap-copied; the caller retains ownership of values.
 *
 * Copyright (c) 2024 NexusMQ Contributors
 * Licensed under the MIT License.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "hash_table.h"

#include <stdlib.h>
#include <string.h>
#include <assert.h>

/* ─── Internal Constants ─────────────────────────────────────────────────── */

#define HT_DEFAULT_CAPACITY  64
#define HT_LOAD_FACTOR_NUM   3   /* 0.75 = 3/4 */
#define HT_LOAD_FACTOR_DEN   4

/* ─── Bucket ─────────────────────────────────────────────────────────────── */

typedef struct {
    char    *key;       /* Heap-allocated copy (NULL = empty bucket) */
    void    *value;
    uint32_t hash;      /* Cached hash for Robin Hood comparisons */
} Bucket;

/* ─── Hash Table Structure ───────────────────────────────────────────────── */

struct HashTable {
    Bucket          *buckets;
    size_t           capacity;      /* Always a power of 2 */
    size_t           size;          /* Number of occupied buckets */
    size_t           mask;          /* capacity - 1 (for fast modulo) */
    ht_value_free_fn value_free;
};

/* ─── Hash Function (FNV-1a) ─────────────────────────────────────────────── */

static uint32_t fnv1a(const char *key)
{
    uint32_t h = 0x811C9DC5u;
    for (const unsigned char *p = (const unsigned char *)key; *p; p++) {
        h ^= *p;
        h *= 0x01000193u;
    }
    return h;
}

/* ─── Helpers ────────────────────────────────────────────────────────────── */

/**
 * Round up to the next power of two.
 */
static size_t next_pow2(size_t n)
{
    if (n == 0) return 1;
    n--;
    n |= n >> 1;
    n |= n >> 2;
    n |= n >> 4;
    n |= n >> 8;
    n |= n >> 16;
#if SIZE_MAX > 0xFFFFFFFFu
    n |= n >> 32;
#endif
    return n + 1;
}

/**
 * Probe distance: how far a bucket is from its ideal position.
 */
static inline size_t probe_distance(const HashTable *ht, uint32_t hash, size_t slot)
{
    return (slot - (hash & ht->mask)) & ht->mask;
}

/**
 * Determine whether we should grow. Threshold = capacity * 3 / 4.
 */
static inline bool should_grow(const HashTable *ht)
{
    return ht->size * HT_LOAD_FACTOR_DEN >= ht->capacity * HT_LOAD_FACTOR_NUM;
}

/* ─── Resize ─────────────────────────────────────────────────────────────── */

/**
 * Grow the table to new_capacity (must be a power of 2).
 * Re-inserts all existing entries via Robin Hood insertion.
 */
static int ht_resize(HashTable *ht, size_t new_capacity)
{
    Bucket *old_buckets  = ht->buckets;
    size_t  old_capacity = ht->capacity;

    Bucket *new_buckets = calloc(new_capacity, sizeof(Bucket));
    if (!new_buckets)
        return -1;

    ht->buckets  = new_buckets;
    ht->capacity = new_capacity;
    ht->mask     = new_capacity - 1;
    ht->size     = 0;

    /* Re-insert all existing entries */
    for (size_t i = 0; i < old_capacity; i++) {
        if (old_buckets[i].key) {
            /* Use ht_insert internally - but we have direct access,
               so we do a raw Robin Hood insert to avoid extra key copies. */
            uint32_t hash = old_buckets[i].hash;
            size_t   idx  = hash & ht->mask;
            Bucket   incoming = old_buckets[i];  /* Move key pointer */

            size_t dist = 0;
            for (;;) {
                if (!ht->buckets[idx].key) {
                    ht->buckets[idx] = incoming;
                    ht->size++;
                    break;
                }

                size_t existing_dist = probe_distance(ht, ht->buckets[idx].hash, idx);
                if (dist > existing_dist) {
                    /* Swap: the incoming element is "poorer" */
                    Bucket tmp = ht->buckets[idx];
                    ht->buckets[idx] = incoming;
                    incoming = tmp;
                    dist = existing_dist;
                }

                idx = (idx + 1) & ht->mask;
                dist++;
            }
        }
    }

    free(old_buckets);
    return 0;
}

/* ─── Public API ─────────────────────────────────────────────────────────── */

HashTable *ht_create(size_t initial_capacity, ht_value_free_fn value_free)
{
    HashTable *ht = malloc(sizeof(HashTable));
    if (!ht) return NULL;

    size_t cap = initial_capacity > 0 ? next_pow2(initial_capacity) : HT_DEFAULT_CAPACITY;

    ht->buckets    = calloc(cap, sizeof(Bucket));
    if (!ht->buckets) {
        free(ht);
        return NULL;
    }

    ht->capacity   = cap;
    ht->size       = 0;
    ht->mask       = cap - 1;
    ht->value_free = value_free;

    return ht;
}

int ht_insert(HashTable *ht, const char *key, void *value)
{
    assert(ht != NULL);
    assert(key != NULL);

    /* Grow if needed */
    if (should_grow(ht)) {
        if (ht_resize(ht, ht->capacity * 2) != 0)
            return -1;
    }

    uint32_t hash = fnv1a(key);
    size_t   idx  = hash & ht->mask;
    size_t   dist = 0;

    /* Prepare the incoming bucket */
    Bucket incoming;
    incoming.key   = NULL;  /* Will be set once we know it's not an update */
    incoming.value = value;
    incoming.hash  = hash;

    for (;;) {
        /* Empty slot: insert here */
        if (!ht->buckets[idx].key) {
            if (!incoming.key) {
                incoming.key = strdup(key);
                if (!incoming.key) return -1;
            }
            ht->buckets[idx] = incoming;
            ht->size++;
            return 0;
        }

        /* Key already exists: update value */
        if (ht->buckets[idx].hash == hash &&
            strcmp(ht->buckets[idx].key, incoming.key ? incoming.key : key) == 0)
        {
            if (ht->value_free && ht->buckets[idx].value)
                ht->value_free(ht->buckets[idx].value);
            ht->buckets[idx].value = value;
            /* If we had already duped the key for a Robin Hood swap, free it */
            if (incoming.key && incoming.key != key)
                free(incoming.key);
            return 0;
        }

        /* Robin Hood: swap if incoming has probed further */
        size_t existing_dist = probe_distance(ht, ht->buckets[idx].hash, idx);
        if (dist > existing_dist) {
            if (!incoming.key) {
                incoming.key = strdup(key);
                if (!incoming.key) return -1;
            }
            Bucket tmp = ht->buckets[idx];
            ht->buckets[idx] = incoming;
            incoming = tmp;
            dist = existing_dist;
        }

        idx = (idx + 1) & ht->mask;
        dist++;
    }
}

void *ht_get(const HashTable *ht, const char *key)
{
    assert(ht != NULL);
    assert(key != NULL);

    uint32_t hash = fnv1a(key);
    size_t   idx  = hash & ht->mask;
    size_t   dist = 0;

    for (;;) {
        if (!ht->buckets[idx].key)
            return NULL;

        /* If the current bucket's probe distance is less than ours,
           the key cannot exist (Robin Hood invariant). */
        size_t d = probe_distance(ht, ht->buckets[idx].hash, idx);
        if (dist > d)
            return NULL;

        if (ht->buckets[idx].hash == hash &&
            strcmp(ht->buckets[idx].key, key) == 0)
        {
            return ht->buckets[idx].value;
        }

        idx = (idx + 1) & ht->mask;
        dist++;
    }
}

bool ht_contains(const HashTable *ht, const char *key)
{
    assert(ht != NULL);
    assert(key != NULL);

    uint32_t hash = fnv1a(key);
    size_t   idx  = hash & ht->mask;
    size_t   dist = 0;

    for (;;) {
        if (!ht->buckets[idx].key)
            return false;

        size_t d = probe_distance(ht, ht->buckets[idx].hash, idx);
        if (dist > d)
            return false;

        if (ht->buckets[idx].hash == hash &&
            strcmp(ht->buckets[idx].key, key) == 0)
            return true;

        idx = (idx + 1) & ht->mask;
        dist++;
    }
}

int ht_remove(HashTable *ht, const char *key)
{
    assert(ht != NULL);
    assert(key != NULL);

    uint32_t hash = fnv1a(key);
    size_t   idx  = hash & ht->mask;
    size_t   dist = 0;

    for (;;) {
        if (!ht->buckets[idx].key)
            return -1;

        size_t d = probe_distance(ht, ht->buckets[idx].hash, idx);
        if (dist > d)
            return -1;

        if (ht->buckets[idx].hash == hash &&
            strcmp(ht->buckets[idx].key, key) == 0)
        {
            /* Found: free key and value */
            free(ht->buckets[idx].key);
            if (ht->value_free && ht->buckets[idx].value)
                ht->value_free(ht->buckets[idx].value);

            /* Backward-shift deletion: move subsequent entries back
               to fill the gap, keeping the Robin Hood invariant. */
            size_t empty = idx;
            size_t next  = (idx + 1) & ht->mask;

            while (ht->buckets[next].key &&
                   probe_distance(ht, ht->buckets[next].hash, next) > 0)
            {
                ht->buckets[empty] = ht->buckets[next];
                empty = next;
                next  = (next + 1) & ht->mask;
            }

            ht->buckets[empty].key   = NULL;
            ht->buckets[empty].value = NULL;
            ht->buckets[empty].hash  = 0;

            ht->size--;
            return 0;
        }

        idx = (idx + 1) & ht->mask;
        dist++;
    }
}

size_t ht_size(const HashTable *ht)
{
    return ht ? ht->size : 0;
}

void ht_iterate(const HashTable *ht, ht_iterate_fn fn, void *user_data)
{
    assert(ht != NULL);
    assert(fn != NULL);

    for (size_t i = 0; i < ht->capacity; i++) {
        if (ht->buckets[i].key) {
            if (!fn(ht->buckets[i].key, ht->buckets[i].value, user_data))
                return;
        }
    }
}

void ht_iterator_init(HashTable *ht, HashTableIterator *iter)
{
    assert(ht != NULL);
    assert(iter != NULL);
    iter->table = ht;
    iter->index = 0;
}

bool ht_iterator_next(HashTableIterator *iter, const char **key, void **value)
{
    assert(iter != NULL);

    while (iter->index < iter->table->capacity) {
        Bucket *b = &iter->table->buckets[iter->index];
        iter->index++;
        if (b->key) {
            if (key)   *key   = b->key;
            if (value) *value = b->value;
            return true;
        }
    }
    return false;
}

void ht_destroy(HashTable *ht)
{
    if (!ht) return;

    for (size_t i = 0; i < ht->capacity; i++) {
        if (ht->buckets[i].key) {
            free(ht->buckets[i].key);
            if (ht->value_free && ht->buckets[i].value)
                ht->value_free(ht->buckets[i].value);
        }
    }

    free(ht->buckets);
    free(ht);
}
