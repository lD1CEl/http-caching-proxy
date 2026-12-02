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
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>

#include "http_parser.h"
#include "cache.h"

#define BUFFER_SIZE 8192

static cache_t *global_cache = NULL;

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

        if (connect(sfd, rp->ai_addr, rp->ai_addrlen) == 0) {
            break;
        }

        close(sfd);
        sfd = -1;
    }

    freeaddrinfo(res);
    return sfd;
}

// Отдельный поток-загрузчик: скачивает ответ с целевого сервера в запись кэша
static void *downloader_thread(void *arg) {
    pthread_detach(pthread_self());

    downloader_arg_t *dl = (downloader_arg_t *)arg;
    cache_entry_t *entry = dl->entry;

    int server_fd = connect_to_host(dl->host, dl->port);
    if (server_fd < 0) {
        cache_entry_finish(entry, CACHE_ERROR);
        cache_entry_release(entry);
        free(dl->upstream_req);
        free(dl);
        return NULL;
    }

    if (send_all(server_fd, dl->upstream_req, strlen(dl->upstream_req)) < 0) {
        close(server_fd);
        cache_entry_finish(entry, CACHE_ERROR);
        cache_entry_release(entry);
        free(dl->upstream_req);
        free(dl);
        return NULL;
    }

    free(dl->upstream_req);
    dl->upstream_req = NULL;

    char buffer[BUFFER_SIZE];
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
            // EOF от сервера
            if (total_downloaded == 0) {
                final_status = CACHE_ERROR;
            }
            break;
        }
        if (cache_entry_append(entry, buffer, (size_t)n) != 0) {
            final_status = CACHE_ERROR;
            break;
        }
        total_downloaded += (size_t)n;
    }

    close(server_fd);
    cache_entry_finish(entry, final_status);
    printf("[Downloader] Finished %s (%zu bytes, status=%s)\n",
           entry->url, total_downloaded,
           final_status == CACHE_COMPLETE ? "COMPLETE" : "ERROR");

    cache_entry_release(entry);
    free(dl);
    return NULL;
}

// Поток обработки одного клиента (читает данные из кэша по мере их появления)
static void *client_thread(void *arg) {
    pthread_detach(pthread_self());

    int client_fd = *(int *)arg;
    free(arg);

    char *req_buf = NULL;
    size_t req_len = 0;

    // 1. Читаем HTTP-запрос от клиента
    if (read_http_request(client_fd, &req_buf, &req_len) != 0) {
        close(client_fd);
        return NULL;
    }

    // 2. Парсим HTTP-запрос
    http_request_t req;
    if (parse_http_request(req_buf, req_len, &req) != 0) {
        const char *bad_req = "HTTP/1.0 400 Bad Request\r\nConnection: close\r\n\r\n";
        send_all(client_fd, bad_req, strlen(bad_req));
        free(req_buf);
        close(client_fd);
        return NULL;
    }
    free(req_buf);

    if (strcasecmp(req.method, "GET") != 0) {
        const char *not_impl = "HTTP/1.0 501 Not Implemented\r\nConnection: close\r\n\r\n";
        send_all(client_fd, not_impl, strlen(not_impl));
        free_http_request(&req);
        close(client_fd);
        return NULL;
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
        close(client_fd);
        return NULL;
    }

    printf("[Proxy] [%s] %s\n", is_creator ? "MISS" : "HIT", cache_key);

    // 4. При промахе кэша запускаем отдельный поток-загрузчик
    if (is_creator) {
        char *upstream_req = build_upstream_request(&req);
        downloader_arg_t *dl = calloc(1, sizeof(downloader_arg_t));
        if (!upstream_req || !dl) {
            free(upstream_req);
            free(dl);
            cache_entry_finish(entry, CACHE_ERROR);
        } else {
            dl->entry = entry;
            memcpy(dl->host, req.host, sizeof(dl->host));
            dl->port = req.port;
            dl->upstream_req = upstream_req;

            // Увеличиваем refcount для потока-загрузчика
            cache_entry_acquire(entry);

            pthread_t dl_tid;
            if (pthread_create(&dl_tid, NULL, downloader_thread, dl) != 0) {
                perror("pthread_create downloader");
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
    close(client_fd);
    return NULL;
}

int main(int argc, char *argv[]) {
    int port = 8080;
    if (argc >= 2) {
        port = atoi(argv[1]);
        if (port <= 0 || port > 65535) {
            fprintf(stderr, "Использование: %s [port]\n", argv[0]);
            return 1;
        }
    }

    signal(SIGPIPE, SIG_IGN);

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
        fprintf(stderr, "[Error] Не удалось привязаться к порту %d.\n", port);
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

    while (1) {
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

        pthread_t tid;
        if (pthread_create(&tid, NULL, client_thread, arg) != 0) {
            perror("pthread_create");
            free(arg);
            close(client_fd);
        }
    }

    close(listen_fd);
    cache_destroy(global_cache);
    return 0;
}
