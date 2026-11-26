#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>

#include "http_parser.h"

#define BUFFER_SIZE 8192

// Функция гарантированной отправки всех данных (защита от partial send)
static ssize_t send_all(int fd, const void *buf, size_t len) {
    size_t total = 0;
    const char *p = (const char *)buf;
    while (total < len) {
        ssize_t n = write(fd, p + total, len - total);
        if (n <= 0) {
            if (n < 0 && (errno == EINTR)) continue; // прервано сигналом - повторяем
            return -1; // соединение разорвано или ошибка
        }
        total += n;
    }
    return total;
}

// Потокобезопасное подключение к целевому серверу через getaddrinfo
static int connect_to_host(const char *host, int port) {
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%d", port);

    struct addrinfo hints, *res = NULL, *rp;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET; // IPv4
    hints.ai_socktype = SOCK_STREAM;

    int err = getaddrinfo(host, port_str, &hints, &res);
    if (err != 0) {
        fprintf(stderr, "[Proxy] getaddrinfo error for %s: %s\n", host, gai_strerror(err));
        return -1;
    }

    int sfd = -1;
    for (rp = res; rp != NULL; rp = rp->ai_next) {
        sfd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (sfd < 0) continue;

        if (connect(sfd, rp->ai_addr, rp->ai_addrlen) == 0) {
            break; // Успешно подключились
        }

        close(sfd);
        sfd = -1;
    }

    freeaddrinfo(res);
    return sfd;
}

// Поток обработки одного клиента
static void *client_thread(void *arg) {
    // Отсоединяем поток, чтобы его ресурсы автоматически очистились при выходе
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

    printf("[Proxy] %s request for http://%s:%d%s\n", req.method, req.host, req.port, req.path);

    // Поддерживаем пока только GET (как требует ТЗ для кэширования)
    if (strcasecmp(req.method, "GET") != 0) {
        const char *not_impl = "HTTP/1.0 501 Not Implemented\r\nConnection: close\r\n\r\n";
        send_all(client_fd, not_impl, strlen(not_impl));
        free_http_request(&req);
        close(client_fd);
        return NULL;
    }

    // 3. Формируем запрос для целевого сервера
    char *upstream_req = build_upstream_request(&req);
    if (!upstream_req) {
        free_http_request(&req);
        close(client_fd);
        return NULL;
    }

    // 4. Подключаемся к целевому серверу
    int server_fd = connect_to_host(req.host, req.port);
    if (server_fd < 0) {
        const char *bad_gw = "HTTP/1.0 502 Bad Gateway\r\nConnection: close\r\n\r\n";
        send_all(client_fd, bad_gw, strlen(bad_gw));
        free(upstream_req);
        free_http_request(&req);
        close(client_fd);
        return NULL;
    }

    // 5. Отправляем запрос на сервер
    if (send_all(server_fd, upstream_req, strlen(upstream_req)) < 0) {
        free(upstream_req);
        free_http_request(&req);
        close(server_fd);
        close(client_fd);
        return NULL;
    }
    free(upstream_req);
    free_http_request(&req);

    // 6. Сквозная передача: читаем из server_fd и сразу пишем в client_fd
    char buffer[BUFFER_SIZE];
    ssize_t bytes_read;
    while ((bytes_read = read(server_fd, buffer, sizeof(buffer))) > 0) {
        if (send_all(client_fd, buffer, bytes_read) < 0) {
            // Клиент отключился посреди передачи
            break;
        }
    }

    // 7. Закрываем оба соединения
    close(server_fd);
    close(client_fd);
    return NULL;
}

int main(int argc, char *argv[]) {
    int port = 8080; // По умолчанию 8080 (так как на 80 часто висит системный сервис/docker)
    if (argc >= 2) {
        port = atoi(argv[1]);
        if (port <= 0 || port > 65535) {
            fprintf(stderr, "Использование: %s [port]\n", argv[0]);
            return 1;
        }
    }

    // Игнорируем SIGPIPE, чтобы сервер не падал, когда клиент обрывает связь
    signal(SIGPIPE, SIG_IGN);

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        perror("socket");
        return 1;
    }

    // SO_REUSEADDR для быстрого перезапуска без ожидания TIME_WAIT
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
        fprintf(stderr, "[Error] Не удалось привязаться к порту %d. Если порт 80 занят, используйте другой, например 8080.\n", port);
        close(listen_fd);
        return 1;
    }

    if (listen(listen_fd, SOMAXCONN) < 0) {
        perror("listen");
        close(listen_fd);
        return 1;
    }

    printf("==========================================\n");
    printf(" HTTP/1.0 Proxy запущен на порту %d\n", port);
    printf(" Ожидание клиентских соединений...\n");
    printf("==========================================\n");

    while (1) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd < 0) {
            if (errno == EINTR) continue;
            perror("accept");
            continue;
        }

        // Выделяем память под дескриптор, чтобы избежать data race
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
    return 0;
}
