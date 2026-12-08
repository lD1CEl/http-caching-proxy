#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>

#include "http_parser.h"
#include "cache.h"

#define BUFFER_SIZE 8192
#define SOCKET_TIMEOUT_SEC 30
#define MAX_RESP_HEADER_BUF 65536

static cache_t *global_cache = NULL;
static volatile sig_atomic_t keep_running = 1;

static pthread_mutex_t active_mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t active_cond = PTHREAD_COND_INITIALIZER;
static size_t active_threads = 0;

static void active_thread_inc(void) {
    pthread_mutex_lock(&active_mtx);
    active_threads++;
    pthread_mutex_unlock(&active_mtx);
}

static void active_thread_dec(void) {
    pthread_mutex_lock(&active_mtx);
    active_threads--;
    if (active_threads == 0) {
        pthread_cond_broadcast(&active_cond);
    }
    pthread_mutex_unlock(&active_mtx);
}

static void handle_shutdown_signal(int sig) {
    (void)sig;
    keep_running = 0;
}

static void set_socket_timeouts(int fd, int sec) {
    struct timeval tv;
    tv.tv_sec = sec;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

typedef struct {
    cache_entry_t *entry;
    char host[256];
    int port;
    char *upstream_req;
} downloader_arg_t;

// Функция гарантированной отправки всех данных (защита от partial send)
static ssize_t send_all(int fd, const void *buf, size_t len) {
    size_t total = 0;
    const char *p = (const char *)buf;
    while (total < len) {
        ssize_t n = write(fd, p + total, len - total);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return -1;
        }
        total += (size_t)n;
    }
    return (ssize_t)total;
}

// Потокобезопасное подключение к целевому серверу через getaddrinfo
static int connect_to_host(const char *host, int port) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%d", port);

    struct addrinfo hints, *res = NULL, *rp;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    int err = getaddrinfo(host, port_str, &hints, &res);
    if (err != 0) {
        fprintf(stderr, "[Downloader] getaddrinfo error for %s: %s\n", host, gai_strerror(err));
        return -1;
    }

    int sfd = -1;
    for (rp = res; rp != NULL; rp = rp->ai_next) {
        sfd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (sfd < 0) continue;

        set_socket_timeouts(sfd, SOCKET_TIMEOUT_SEC);

        if (connect(sfd, rp->ai_addr, rp->ai_addrlen) == 0) {
            break;
        }

        close(sfd);
        sfd = -1;
    }

    freeaddrinfo(res);
    return sfd;
}

static void downloader_work(downloader_arg_t *dl) {
    cache_entry_t *entry = dl->entry;

    int server_fd = connect_to_host(dl->host, dl->port);
    if (server_fd < 0) {
        cache_remove(global_cache, entry);
        cache_entry_finish(entry, CACHE_ERROR);
        cache_entry_release(entry);
        free(dl->upstream_req);
        free(dl);
        return;
    }

    if (send_all(server_fd, dl->upstream_req, strlen(dl->upstream_req)) < 0) {
        close(server_fd);
        cache_remove(global_cache, entry);
        cache_entry_finish(entry, CACHE_ERROR);
        cache_entry_release(entry);
        free(dl->upstream_req);
        free(dl);
        return;
    }

    free(dl->upstream_req);
    dl->upstream_req = NULL;

    char buffer[BUFFER_SIZE];
    char hdr_buf[MAX_RESP_HEADER_BUF];
    size_t hdr_accum = 0;
    int status_checked = 0;
    int headers_parsed = 0;
    int is_cacheable = 1;
    int http_status = 0;
    long long content_length = -1;
    size_t headers_len = 0;

    size_t total_downloaded = 0;
    cache_status_t final_status = CACHE_COMPLETE;

    while (1) {
        ssize_t n = read(server_fd, buffer, sizeof(buffer));
        if (n < 0) {
            if (errno == EINTR) continue;
            final_status = CACHE_ERROR;
            break;
        }
        if (n == 0) {
            break;
        }

        if (!headers_parsed && hdr_accum < sizeof(hdr_buf) - 1) {
            size_t avail = sizeof(hdr_buf) - 1 - hdr_accum;
            size_t copy_len = (size_t)n < avail ? (size_t)n : avail;
            memcpy(hdr_buf + hdr_accum, buffer, copy_len);
            hdr_accum += copy_len;
            hdr_buf[hdr_accum] = '\0';

            if (!status_checked) {
                char *line_end = strstr(hdr_buf, "\r\n");
                if (!line_end) line_end = strchr(hdr_buf, '\n');
                if (line_end) {
                    status_checked = 1;
                    int major = 0, minor = 0, code = 0;
                    if (sscanf(hdr_buf, "HTTP/%d.%d %d", &major, &minor, &code) == 3) {
                        http_status = code;
                    }
                    if (http_status != 200) {
                        is_cacheable = 0;
                        cache_remove(global_cache, entry);
                    }
                }
            }

            size_t sep_len = 4;
            char *hdr_end = strstr(hdr_buf, "\r\n\r\n");
            if (!hdr_end) {
                hdr_end = strstr(hdr_buf, "\n\n");
                sep_len = 2;
            }
            if (hdr_end) {
                headers_parsed = 1;
                headers_len = (size_t)(hdr_end - hdr_buf) + sep_len;

                char saved = *hdr_end;
                *hdr_end = '\0';
                char *cl_line = strcasestr(hdr_buf, "\nContent-Length:");
                if (cl_line) {
                    long long cl = -1;
                    if (sscanf(cl_line + 1, "%*[^:]: %lld", &cl) == 1 && cl >= 0) {
                        content_length = cl;
                    }
                }
                *hdr_end = saved;
            } else if (hdr_accum == sizeof(hdr_buf) - 1) {
                status_checked = 1;
                is_cacheable = 0;
                cache_remove(global_cache, entry);
            }
        }

        if (cache_entry_append(entry, buffer, (size_t)n) != 0) {
            final_status = CACHE_ERROR;
            break;
        }
        total_downloaded += (size_t)n;
    }

    close(server_fd);

    if (total_downloaded == 0 || (!headers_parsed && hdr_accum < sizeof(hdr_buf) - 1)) {
        final_status = CACHE_ERROR;
    } else if (headers_parsed && content_length >= 0) {
        size_t body_len = total_downloaded - headers_len;
        if (body_len < (size_t)content_length) {
            fprintf(stderr, "[Downloader] Premature EOF for %s: got %zu of %lld body bytes\n",
                    entry->url, body_len, content_length);
            final_status = CACHE_ERROR;
        }
    }

    if (final_status == CACHE_ERROR || !is_cacheable) {
        cache_remove(global_cache, entry);
    }

    cache_entry_finish(entry, final_status);
    printf("[Downloader] Finished %s (HTTP %d, %zu bytes, status=%s, cached=%s)\n",
           entry->url, http_status, total_downloaded,
           final_status == CACHE_COMPLETE ? "COMPLETE" : "ERROR",
           (final_status == CACHE_COMPLETE && is_cacheable) ? "YES" : "NO");
    fflush(stdout);

    cache_entry_release(entry);
    free(dl);
}

// Отдельный поток-загрузчик: скачивает ответ с целевого сервера в запись кэша
static void *downloader_thread(void *arg) {
    pthread_detach(pthread_self());
    downloader_work((downloader_arg_t *)arg);
    active_thread_dec();
    return NULL;
}

static void client_work(int client_fd) {
    char *req_buf = NULL;
    size_t req_len = 0;

    // 1. Читаем HTTP-запрос от клиента
    if (read_http_request(client_fd, &req_buf, &req_len) != 0) {
        return;
    }

    // 2. Парсим HTTP-запрос
    http_request_t req;
    if (parse_http_request(req_buf, req_len, &req) != 0) {
        const char *bad_req = "HTTP/1.0 400 Bad Request\r\nConnection: close\r\n\r\n";
        send_all(client_fd, bad_req, strlen(bad_req));
        free(req_buf);
        return;
    }
    free(req_buf);

    if (strcasecmp(req.method, "GET") != 0) {
        const char *not_impl = "HTTP/1.0 501 Not Implemented\r\nConnection: close\r\n\r\n";
        send_all(client_fd, not_impl, strlen(not_impl));
        free_http_request(&req);
        return;
    }

    // 3. Формируем нормализованный ключ кэша
    char cache_key[2560];
    snprintf(cache_key, sizeof(cache_key), "http://%s:%d%s", req.host, req.port, req.path);

    int is_creator = 0;
    cache_entry_t *entry = cache_get_or_create(global_cache, cache_key, &is_creator);
    if (!entry) {
        const char *err_resp = "HTTP/1.0 500 Internal Server Error\r\nConnection: close\r\n\r\n";
        send_all(client_fd, err_resp, strlen(err_resp));
        free_http_request(&req);
        return;
    }

    printf("[Proxy] [%s] %s\n", is_creator ? "MISS" : "HIT", cache_key);
    fflush(stdout);

    // 4. При промахе кэша запускаем отдельный поток-загрузчик
    if (is_creator) {
        char *upstream_req = build_upstream_request(&req);
        downloader_arg_t *dl = calloc(1, sizeof(downloader_arg_t));
        if (!upstream_req || !dl) {
            free(upstream_req);
            free(dl);
            cache_remove(global_cache, entry);
            cache_entry_finish(entry, CACHE_ERROR);
        } else {
            dl->entry = entry;
            memcpy(dl->host, req.host, sizeof(dl->host));
            dl->port = req.port;
            dl->upstream_req = upstream_req;

            // Увеличиваем refcount для потока-загрузчика
            cache_entry_acquire(entry);
            active_thread_inc();

            pthread_t dl_tid;
            if (pthread_create(&dl_tid, NULL, downloader_thread, dl) != 0) {
                perror("pthread_create downloader");
                active_thread_dec();
                cache_remove(global_cache, entry);
                cache_entry_finish(entry, CACHE_ERROR);
                cache_entry_release(entry);
                free(upstream_req);
                free(dl);
            }
        }
    }
    free_http_request(&req);

    // 5. Потоковая отдача данных клиенту из кэша по мере их загрузки
    char buffer[BUFFER_SIZE];
    size_t offset = 0;
    while (1) {
        ssize_t n = cache_entry_read(entry, offset, buffer, sizeof(buffer));
        if (n < 0) {
            if (offset == 0) {
                const char *bad_gw = "HTTP/1.0 502 Bad Gateway\r\nConnection: close\r\n\r\n";
                send_all(client_fd, bad_gw, strlen(bad_gw));
            }
            break;
        }
        if (n == 0) {
            break; // Конец ответа (EOF)
        }
        if (send_all(client_fd, buffer, (size_t)n) < 0) {
            // Клиент закрыл соединение; загрузчик продолжит докачивать в кэш
            break;
        }
        offset += (size_t)n;
    }

    cache_entry_release(entry);
}

// Поток обработки одного клиента (читает данные из кэша по мере их появления)
static void *client_thread(void *arg) {
    pthread_detach(pthread_self());

    int client_fd = *(int *)arg;
    free(arg);

    set_socket_timeouts(client_fd, SOCKET_TIMEOUT_SEC);
    client_work(client_fd);
    close(client_fd);
    active_thread_dec();
    return NULL;
}

int main(int argc, char *argv[]) {
    int port = 80;
    if (argc >= 2) {
        port = atoi(argv[1]);
        if (port <= 0 || port > 65535) {
            fprintf(stderr, "Использование: %s [port]\n", argv[0]);
            return 1;
        }
    }

    signal(SIGPIPE, SIG_IGN);

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_shutdown_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; // без SA_RESTART, чтобы accept() прерывался с EINTR
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    global_cache = cache_create();
    if (!global_cache) {
        fprintf(stderr, "Не удалось инициализировать кэш\n");
        return 1;
    }

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        perror("socket");
        cache_destroy(global_cache);
        return 1;
    }

    int opt = 1;
    if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt SO_REUSEADDR");
    }

    struct sockaddr_in server_addr;
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    server_addr.sin_port = htons(port);

    if (bind(listen_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("bind");
        fprintf(stderr, "[Error] Не удалось привязаться к порту %d (для порта 80 нужны права root и свободный порт; можно указать другой: %s 8080).\n", port, argv[0]);
        close(listen_fd);
        cache_destroy(global_cache);
        return 1;
    }

    if (listen(listen_fd, SOMAXCONN) < 0) {
        perror("listen");
        close(listen_fd);
        cache_destroy(global_cache);
        return 1;
    }

    printf("==========================================\n");
    printf(" Caching HTTP/1.0 Proxy запущен на порту %d\n", port);
    printf(" Ожидание клиентских соединений...\n");
    printf("==========================================\n");
    fflush(stdout);

    while (keep_running) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }

        int *arg = malloc(sizeof(int));
        if (!arg) {
            close(client_fd);
            continue;
        }
        *arg = client_fd;

        active_thread_inc();
        pthread_t tid;
        if (pthread_create(&tid, NULL, client_thread, arg) != 0) {
            perror("pthread_create");
            active_thread_dec();
            free(arg);
            close(client_fd);
        }
    }

    printf("\n[Proxy] Завершение работы, ожидание активных потоков...\n");
    fflush(stdout);
    close(listen_fd);

    pthread_mutex_lock(&active_mtx);
    while (active_threads > 0) {
        pthread_cond_wait(&active_cond, &active_mtx);
    }
    pthread_mutex_unlock(&active_mtx);

    cache_destroy(global_cache);
    printf("[Proxy] Сервер корректно остановлен.\n");
    return 0;
}
