#ifndef CACHE_H
#define CACHE_H

#include <stddef.h>
#include <sys/types.h>
#include <pthread.h>

#define HASH_BUCKETS 256
#define MAX_CACHE_ENTRY_SIZE (64 * 1024 * 1024)

typedef enum {
    CACHE_DOWNLOADING,
    CACHE_COMPLETE,
    CACHE_ERROR
} cache_status_t;

typedef struct cache_entry {
    char *url;
    char *data;
    size_t size;
    size_t capacity;
    cache_status_t status;
    int refcount;
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    struct cache_entry *next;
} cache_entry_t;

typedef struct {
    cache_entry_t *buckets[HASH_BUCKETS];
    pthread_mutex_t locks[HASH_BUCKETS];
} cache_t;

// Создание и уничтожение кэша
cache_t *cache_create(void);
void cache_destroy(cache_t *cache);

// Поиск или создание записи по URL.
// Если запись создана этим вызовом, *is_creator = 1, иначе 0.
// Возвращает запись с увеличенным refcount.
cache_entry_t *cache_get_or_create(cache_t *cache, const char *url, int *is_creator);

// Отвязывает конкретную запись из хэш-таблицы кэша (уменьшая refcount кэша на 1).
// Активные читатели и загрузчик продолжают безопасно работать с записью до обнуления refcount.
void cache_remove(cache_t *cache, cache_entry_t *entry);

// Дополнительное увеличение счетчика ссылок (например, при передаче в поток-загрузчик)
void cache_entry_acquire(cache_entry_t *entry);

// Добавление данных в запись (вызывается загрузчиком) и пробуждение читателей
int cache_entry_append(cache_entry_t *entry, const char *buf, size_t len);

// Завершение загрузки (CACHE_COMPLETE или CACHE_ERROR) и пробуждение читателей
void cache_entry_finish(cache_entry_t *entry, cache_status_t final_status);

// Потоковое чтение из записи начиная с offset.
// Блокируется на cond, если данных еще нет и загрузка идет.
// Возвращает: >0 (кол-во прочитанных байт), 0 (конец данных), -1 (ошибка).
ssize_t cache_entry_read(cache_entry_t *entry, size_t offset, char *out_buf, size_t max_len);

// Освобождение ссылки на запись (уменьшает refcount)
void cache_entry_release(cache_entry_t *entry);

#endif
