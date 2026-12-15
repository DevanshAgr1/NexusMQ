/**
 * NexusMQ - Generic Hash Table (Robin Hood Hashing)
 *
 * Open addressing hash table with Robin Hood hashing for optimal
 * probe sequences, dynamic resizing at 0.75 load factor, and
 * iterator support.
 *
 * Copyright (c) 2024 NexusMQ Contributors
 * Licensed under the MIT License.
 */

#pragma once

#include <stddef.h>
#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ─── Types ──────────────────────────────────────────────────────────────── */

typedef struct HashTable HashTable;

/**
 * Iterator for traversing all entries in the hash table.
 */
typedef struct {
    HashTable  *table;
    size_t      index;      /* Current bucket index */
} HashTableIterator;

/**
 * Callback for ht_iterate(). Return false to stop iteration.
 */
typedef bool (*ht_iterate_fn)(const char *key, void *value, void *user_data);

/**
 * Optional destructor for values when entries are removed or the table
 * is destroyed. Called with the value pointer; the key is freed internally.
 */
typedef void (*ht_value_free_fn)(void *value);

/* ─── API Functions ──────────────────────────────────────────────────────── */

/**
 * Create a new hash table.
 *
 * @param initial_capacity  Hint for initial number of buckets (rounded up
 *                          to power of 2). Pass 0 for default (64).
 * @param value_free        Optional destructor called on values during
 *                          remove/destroy. Pass NULL if values should not
 *                          be freed.
 * @return  New hash table, or NULL on allocation failure.
 */
HashTable *ht_create(size_t initial_capacity, ht_value_free_fn value_free);

/**
 * Insert or update a key-value pair.
 *
 * The key string is copied internally. If the key already exists, the old
 * value is freed (via value_free if set) and replaced.
 *
 * @param ht     Hash table.
 * @param key    Null-terminated string key (must not be NULL).
 * @param value  Pointer to value (may be NULL).
 * @return  0 on success, -1 on allocation failure.
 */
int ht_insert(HashTable *ht, const char *key, void *value);

/**
 * Look up a key.
 *
 * @param ht   Hash table.
 * @param key  Key to look up.
 * @return  Pointer to the value, or NULL if not found.
 *          Note: NULL is also a valid stored value; use ht_contains()
 *          to disambiguate.
 */
void *ht_get(const HashTable *ht, const char *key);

/**
 * Check if a key exists.
 *
 * @param ht   Hash table.
 * @param key  Key to check.
 * @return  true if the key exists, false otherwise.
 */
bool ht_contains(const HashTable *ht, const char *key);

/**
 * Remove a key-value pair.
 *
 * The value is freed via value_free if set.
 *
 * @param ht   Hash table.
 * @param key  Key to remove.
 * @return  0 if removed, -1 if key not found.
 */
int ht_remove(HashTable *ht, const char *key);

/**
 * Get the number of entries in the hash table.
 */
size_t ht_size(const HashTable *ht);

/**
 * Iterate over all entries, calling fn for each.
 *
 * @param ht         Hash table.
 * @param fn         Callback invoked with (key, value, user_data).
 *                   Return false from fn to stop early.
 * @param user_data  Opaque pointer passed to fn.
 */
void ht_iterate(const HashTable *ht, ht_iterate_fn fn, void *user_data);

/**
 * Initialize an iterator for manual traversal.
 *
 * @param ht    Hash table.
 * @param iter  Iterator to initialize.
 */
void ht_iterator_init(HashTable *ht, HashTableIterator *iter);

/**
 * Advance the iterator to the next entry.
 *
 * @param iter   Iterator.
 * @param key    Output: pointer to the key string (do not free).
 * @param value  Output: pointer to the value.
 * @return  true if an entry was returned, false if iteration is complete.
 */
bool ht_iterator_next(HashTableIterator *iter, const char **key, void **value);

/**
 * Destroy the hash table and free all memory.
 *
 * Values are freed via value_free if set during creation.
 */
void ht_destroy(HashTable *ht);

#ifdef __cplusplus
}
#endif
