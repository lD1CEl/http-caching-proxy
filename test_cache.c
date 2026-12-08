#define _POSIX_C_SOURCE 200809L
#include "cache.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static void test_basic(void) {
    printf("[Test 1] Basic create, append, read, finish, release...\n");
    cache_t *c = cache_create();
    assert(c != NULL);

    int is_creator = 0;
    cache_entry_t *e1 = cache_get_or_create(c, "http://example.com/a", &is_creator);
    assert(e1 != NULL && is_creator == 1);

    const char *msg = "Hello, HTTP/1.0 Cache!";
    assert(cache_entry_append(e1, msg, strlen(msg)) == 0);
    cache_entry_finish(e1, CACHE_COMPLETE);

    int is_creator2 = 1;
    cache_entry_t *e2 = cache_get_or_create(c, "http://example.com/a", &is_creator2);
    assert(e2 == e1 && is_creator2 == 0);

    char buf[128];
    ssize_t n = cache_entry_read(e2, 0, buf, sizeof(buf) - 1);
    assert(n == (ssize_t)strlen(msg));
    buf[n] = '\0';
    assert(strcmp(buf, msg) == 0);

    assert(cache_entry_read(e2, (size_t)n, buf, sizeof(buf)) == 0);

    cache_entry_release(e1);
    cache_entry_release(e2);
    cache_destroy(c);
    printf("  PASS\n");
}

typedef struct {
    cache_t *cache;
    const char *url;
    int id;
    int is_creator;
    char received[4096];
    size_t received_len;
} worker_arg_t;

static void *streaming_writer(void *arg) {
    cache_entry_t *e = (cache_entry_t *)arg;
    const char *chunks[] = {"CHUNK1-", "CHUNK2-", "CHUNK3-", "END"};
    struct timespec ts = {0, 10 * 1000 * 1000};
    for (int i = 0; i < 4; i++) {
        nanosleep(&ts, NULL); // 10ms имитация сети
        assert(cache_entry_append(e, chunks[i], strlen(chunks[i])) == 0);
    }
    cache_entry_finish(e, CACHE_COMPLETE);
    cache_entry_release(e);
    return NULL;
}

static void *streaming_reader(void *arg) {
    worker_arg_t *w = (worker_arg_t *)arg;
    cache_entry_t *e = cache_get_or_create(w->cache, w->url, &w->is_creator);
    assert(e != NULL);

    size_t offset = 0;
    char buf[8];
    while (1) {
        ssize_t n = cache_entry_read(e, offset, buf, sizeof(buf));
        if (n < 0) {
            fprintf(stderr, "Reader %d error!\n", w->id);
            exit(1);
        }
        if (n == 0) break;
        memcpy(w->received + offset, buf, (size_t)n);
        offset += (size_t)n;
    }
    w->received[offset] = '\0';
    w->received_len = offset;
    cache_entry_release(e);
    return NULL;
}

static void test_concurrent_streaming(void) {
    printf("[Test 2] Concurrent streaming (1 writer, 4 readers)...\n");
    cache_t *c = cache_create();
    int is_creator = 0;
    const char *url = "http://example.com/stream";
    cache_entry_t *e = cache_get_or_create(c, url, &is_creator);
    assert(e != NULL && is_creator == 1);

    pthread_t writer_tid;
    pthread_t reader_tids[4];
    worker_arg_t args[4];

    assert(pthread_create(&writer_tid, NULL, streaming_writer, e) == 0);
    for (int i = 0; i < 4; i++) {
        memset(&args[i], 0, sizeof(args[i]));
        args[i].cache = c;
        args[i].url = url;
        args[i].id = i;
        assert(pthread_create(&reader_tids[i], NULL, streaming_reader, &args[i]) == 0);
    }

    pthread_join(writer_tid, NULL);
    for (int i = 0; i < 4; i++) {
        pthread_join(reader_tids[i], NULL);
        assert(args[i].is_creator == 0);
        assert(strcmp(args[i].received, "CHUNK1-CHUNK2-CHUNK3-END") == 0);
    }

    cache_destroy(c);
    printf("  PASS\n");
}

static void test_error_status(void) {
    printf("[Test 3] Error status & re-creation...\n");
    cache_t *c = cache_create();
    int is_creator = 0;
    cache_entry_t *e1 = cache_get_or_create(c, "http://example.com/err", &is_creator);
    assert(is_creator == 1);
    cache_entry_finish(e1, CACHE_ERROR);

    char buf[16];
    assert(cache_entry_read(e1, 0, buf, sizeof(buf)) == -1);
    cache_entry_release(e1);

    // Повторный запрос должен создать новую запись (старая с ошибкой удаляется)
    cache_entry_t *e2 = cache_get_or_create(c, "http://example.com/err", &is_creator);
    assert(e2 != NULL && is_creator == 1);
    cache_entry_finish(e2, CACHE_COMPLETE);
    cache_entry_release(e2);

    cache_destroy(c);
    printf("  PASS\n");
}

static void test_remove_while_reading(void) {
    printf("[Test 4] cache_remove unlinks from hash table while active reader finishes...\n");
    cache_t *c = cache_create();
    int is_creator = 0;
    cache_entry_t *e1 = cache_get_or_create(c, "http://example.com/404", &is_creator);
    assert(e1 != NULL && is_creator == 1);

    int is_creator2 = 1;
    cache_entry_t *e_reader = cache_get_or_create(c, "http://example.com/404", &is_creator2);
    assert(e_reader == e1 && is_creator2 == 0);

    const char *hdr = "HTTP/1.0 404 Not Found\r\n\r\n";
    assert(cache_entry_append(e1, hdr, strlen(hdr)) == 0);
    cache_remove(c, e1);

    // Новый клиент уже не находит e1 в таблице и создает новую запись e2
    int is_creator3 = 0;
    cache_entry_t *e2 = cache_get_or_create(c, "http://example.com/404", &is_creator3);
    assert(e2 != NULL && is_creator3 == 1 && e2 != e1);

    const char *body = "Page missing";
    assert(cache_entry_append(e1, body, strlen(body)) == 0);
    cache_entry_finish(e1, CACHE_COMPLETE);

    char received[128];
    size_t offset = 0;
    while (1) {
        ssize_t n = cache_entry_read(e_reader, offset, received + offset, sizeof(received) - 1 - offset);
        assert(n >= 0);
        if (n == 0) break;
        offset += (size_t)n;
    }
    received[offset] = '\0';
    assert(strcmp(received, "HTTP/1.0 404 Not Found\r\n\r\nPage missing") == 0);

    cache_entry_release(e1);
    cache_entry_release(e_reader);
    cache_entry_finish(e2, CACHE_COMPLETE);
    cache_entry_release(e2);
    cache_destroy(c);
    printf("  PASS\n");
}

static void test_invalid_args(void) {
    printf("[Test 5] Invalid arguments & boundary checks...\n");
    int is_creator = 0;
    assert(cache_get_or_create(NULL, "http://a", &is_creator) == NULL);

    cache_t *c = cache_create();
    assert(cache_get_or_create(c, NULL, &is_creator) == NULL);
    assert(cache_get_or_create(c, "http://a", NULL) == NULL);

    cache_entry_t *e = cache_get_or_create(c, "http://a", &is_creator);
    assert(e != NULL);
    char buf[8];
    assert(cache_entry_read(e, 0, NULL, sizeof(buf)) == -1);
    assert(cache_entry_read(e, 0, buf, 0) == -1);
    assert(cache_entry_append(e, NULL, 10) == -1);

    cache_entry_finish(e, CACHE_COMPLETE);
    cache_entry_release(e);
    cache_destroy(c);
    printf("  PASS\n");
}

int main(void) {
    test_basic();
    test_concurrent_streaming();
    test_error_status();
    test_remove_while_reading();
    test_invalid_args();
    printf("All cache tests PASSED!\n");
    return 0;
}
