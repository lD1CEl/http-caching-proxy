#define _POSIX_C_SOURCE 200809L
#include "cache.h"
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#define INITIAL_ENTRY_CAPACITY 4096

// Хэш-функция djb2 для строк
static unsigned long hash_url(const char *str) {
    unsigned long hash = 5381;
    int c;
    while ((c = (unsigned char)*str++)) {
        hash = ((hash << 5) + hash) + (unsigned long)c;
    }
    return hash % HASH_BUCKETS;
}

cache_t *cache_create(void) {
    cache_t *cache = calloc(1, sizeof(cache_t));
    if (!cache) return NULL;
    for (int i = 0; i < HASH_BUCKETS; i++) {
        if (pthread_mutex_init(&cache->locks[i], NULL) != 0) {
            for (int j = 0; j < i; j++) {
                pthread_mutex_destroy(&cache->locks[j]);
            }
            free(cache);
            return NULL;
        }
    }
    return cache;
}

void cache_destroy(cache_t *cache) {
    if (!cache) return;
    for (int i = 0; i < HASH_BUCKETS; i++) {
        pthread_mutex_lock(&cache->locks[i]);
        cache_entry_t *curr = cache->buckets[i];
        while (curr) {
            cache_entry_t *next = curr->next;
            curr->next = NULL;
            cache_entry_release(curr);
            curr = next;
        }
        cache->buckets[i] = NULL;
        pthread_mutex_unlock(&cache->locks[i]);
        pthread_mutex_destroy(&cache->locks[i]);
    }
    free(cache);
}

static cache_entry_t *entry_create(const char *url) {
    cache_entry_t *entry = calloc(1, sizeof(cache_entry_t));
    if (!entry) return NULL;

    entry->url = strdup(url);
    entry->data = malloc(INITIAL_ENTRY_CAPACITY);
    if (!entry->url || !entry->data) {
        free(entry->url);
        free(entry->data);
        free(entry);
        return NULL;
    }

    if (pthread_mutex_init(&entry->mutex, NULL) != 0) {
        free(entry->url);
        free(entry->data);
        free(entry);
        return NULL;
    }
    if (pthread_cond_init(&entry->cond, NULL) != 0) {
        pthread_mutex_destroy(&entry->mutex);
        free(entry->url);
        free(entry->data);
        free(entry);
        return NULL;
    }

    entry->size = 0;
    entry->capacity = INITIAL_ENTRY_CAPACITY;
    entry->status = CACHE_DOWNLOADING;
    entry->refcount = 2; // 1 для кэша + 1 для создателя
    entry->next = NULL;
    return entry;
}

cache_entry_t *cache_get_or_create(cache_t *cache, const char *url, int *is_creator) {
    if (!cache || !url || !is_creator) return NULL;

    unsigned long idx = hash_url(url);
    pthread_mutex_lock(&cache->locks[idx]);

    cache_entry_t *prev = NULL;
    cache_entry_t *curr = cache->buckets[idx];
    while (curr) {
        if (strcmp(curr->url, url) == 0) {
            pthread_mutex_lock(&curr->mutex);
            if (curr->status == CACHE_ERROR) {
                // Удаляем битую запись из корзины, чтобы перекачать заново
                pthread_mutex_unlock(&curr->mutex);
                if (prev) prev->next = curr->next;
                else cache->buckets[idx] = curr->next;
                curr->next = NULL;
                cache_entry_release(curr);
                break;
            }
            curr->refcount++;
            pthread_mutex_unlock(&curr->mutex);
            pthread_mutex_unlock(&cache->locks[idx]);
            *is_creator = 0;
            return curr;
        }
        prev = curr;
        curr = curr->next;
    }

    cache_entry_t *new_entry = entry_create(url);
    if (!new_entry) {
        pthread_mutex_unlock(&cache->locks[idx]);
        *is_creator = 0;
        return NULL;
    }

    new_entry->next = cache->buckets[idx];
    cache->buckets[idx] = new_entry;
    pthread_mutex_unlock(&cache->locks[idx]);

    *is_creator = 1;
    return new_entry;
}

void cache_remove(cache_t *cache, cache_entry_t *entry) {
    if (!cache || !entry) return;

    unsigned long idx = hash_url(entry->url);
    pthread_mutex_lock(&cache->locks[idx]);

    cache_entry_t *prev = NULL;
    cache_entry_t *curr = cache->buckets[idx];
    int removed = 0;
    while (curr) {
        if (curr == entry) {
            if (prev) prev->next = curr->next;
            else cache->buckets[idx] = curr->next;
            curr->next = NULL;
            removed = 1;
            break;
        }
        prev = curr;
        curr = curr->next;
    }

    pthread_mutex_unlock(&cache->locks[idx]);

    if (removed) {
        cache_entry_release(entry);
    }
}

void cache_entry_acquire(cache_entry_t *entry) {
    if (!entry) return;
    pthread_mutex_lock(&entry->mutex);
    entry->refcount++;
    pthread_mutex_unlock(&entry->mutex);
}

int cache_entry_append(cache_entry_t *entry, const char *buf, size_t len) {
    if (!entry) return -1;
    if (len == 0) return 0;
    if (!buf) return -1;

    pthread_mutex_lock(&entry->mutex);
    if (len > SIZE_MAX - entry->size || entry->size + len > MAX_CACHE_ENTRY_SIZE) {
        pthread_mutex_unlock(&entry->mutex);
        return -1;
    }

    size_t needed = entry->size + len;
    if (needed > entry->capacity) {
        size_t new_cap = entry->capacity;
        while (new_cap < needed) {
            if (new_cap > SIZE_MAX / 2) {
                new_cap = needed;
                break;
            }
            new_cap *= 2;
        }
        if (new_cap > MAX_CACHE_ENTRY_SIZE) {
            new_cap = MAX_CACHE_ENTRY_SIZE;
        }
        char *new_data = realloc(entry->data, new_cap);
        if (!new_data) {
            pthread_mutex_unlock(&entry->mutex);
            return -1;
        }
        entry->data = new_data;
        entry->capacity = new_cap;
    }

    memcpy(entry->data + entry->size, buf, len);
    entry->size += len;
    pthread_cond_broadcast(&entry->cond);
    pthread_mutex_unlock(&entry->mutex);
    return 0;
}

void cache_entry_finish(cache_entry_t *entry, cache_status_t final_status) {
    if (!entry) return;
    pthread_mutex_lock(&entry->mutex);
    entry->status = final_status;
    pthread_cond_broadcast(&entry->cond);
    pthread_mutex_unlock(&entry->mutex);
}

ssize_t cache_entry_read(cache_entry_t *entry, size_t offset, char *out_buf, size_t max_len) {
    if (!entry || !out_buf || max_len == 0) return -1;

    pthread_mutex_lock(&entry->mutex);
    while (offset >= entry->size && entry->status == CACHE_DOWNLOADING) {
        pthread_cond_wait(&entry->cond, &entry->mutex);
    }

    if (offset < entry->size) {
        size_t avail = entry->size - offset;
        size_t to_copy = avail < max_len ? avail : max_len;
        if (to_copy > (size_t)SSIZE_MAX) {
            to_copy = (size_t)SSIZE_MAX;
        }
        memcpy(out_buf, entry->data + offset, to_copy);
        pthread_mutex_unlock(&entry->mutex);
        return (ssize_t)to_copy;
    }

    ssize_t res = (entry->status == CACHE_COMPLETE) ? 0 : -1;
    pthread_mutex_unlock(&entry->mutex);
    return res;
}

void cache_entry_release(cache_entry_t *entry) {
    if (!entry) return;

    pthread_mutex_lock(&entry->mutex);
    entry->refcount--;
    int should_free = (entry->refcount == 0);
    pthread_mutex_unlock(&entry->mutex);

    if (should_free) {
        pthread_mutex_destroy(&entry->mutex);
        pthread_cond_destroy(&entry->cond);
        free(entry->url);
        free(entry->data);
        free(entry);
    }
}
