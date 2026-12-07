#define _GNU_SOURCE
#include "http_parser.h"
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>

#define MAX_HEADER_SIZE (64 * 1024)
#define CHUNK_SIZE 1024

int read_http_request(int fd, char **out_buf, size_t *out_len) {
    size_t capacity = CHUNK_SIZE;
    size_t total = 0;
    char *buf = malloc(capacity);
    if (!buf) return -1;

    while (1) {
        if (total + CHUNK_SIZE + 1 > capacity) {
            capacity *= 2;
            if (capacity > MAX_HEADER_SIZE) {
                free(buf);
                return -1; // Слишком большой заголовок
            }
            char *new_buf = realloc(buf, capacity);
            if (!new_buf) {
                free(buf);
                return -1;
            }
            buf = new_buf;
        }

        ssize_t n = read(fd, buf + total, CHUNK_SIZE);
        if (n < 0) {
            if (errno == EINTR) continue;
            free(buf);
            return -1;
        }
        if (n == 0) {
            free(buf);
            return -1;
        }

        total += n;
        buf[total] = '\0';

        // Ищем конец заголовков: \r\n\r\n
        char *end = strstr(buf, "\r\n\r\n");
        if (end) {
            *out_buf = buf;
            *out_len = total;
            return 0;
        }
    }
}

int parse_http_request(const char *buf, size_t len, http_request_t *req) {
    (void)len;
    memset(req, 0, sizeof(*req));
    req->port = 80;

    // Ищем конец первой строки (request line)
    const char *line_end = strstr(buf, "\r\n");
    if (!line_end) return -1;

    char line[4096];
    size_t line_len = line_end - buf;
    if (line_len >= sizeof(line)) return -1;
    memcpy(line, buf, line_len);
    line[line_len] = '\0';

    char raw_uri[2048];
    if (sscanf(line, "%15s %2047s %15s", req->method, raw_uri, req->version) != 3) {
        return -1;
    }

    // Сохраняем заголовки (всё, что после первой строки)
    const char *headers_start = line_end + 2;
    req->raw_headers = strdup(headers_start);

    // Разбираем URI
    const char *p = raw_uri;
    if (strncasecmp(p, "http://", 7) == 0) {
        p += 7; // Пропускаем http://

        // Ищем где заканчивается host[:port]
        const char *slash = strchr(p, '/');
        const char *question = strchr(p, '?');
        const char *host_end = slash;
        if (!host_end || (question && question < host_end)) {
            host_end = question;
        }

        char hostport[sizeof(req->host)];
        if (host_end) {
            size_t hp_len = host_end - p;
            if (hp_len >= sizeof(hostport)) return -1;
            memcpy(hostport, p, hp_len);
            hostport[hp_len] = '\0';
            snprintf(req->path, sizeof(req->path), "%s", host_end);
        } else {
            if (strlen(p) >= sizeof(hostport)) return -1;
            strncpy(hostport, p, sizeof(hostport) - 1);
            hostport[sizeof(hostport) - 1] = '\0';
            snprintf(req->path, sizeof(req->path), "/");
        }

        // Проверяем, есть ли порт в hostport
        char *colon = strchr(hostport, ':');
        if (colon) {
            *colon = '\0';
            req->port = atoi(colon + 1);
            if (req->port <= 0 || req->port > 65535) req->port = 80;
        }
        strncpy(req->host, hostport, sizeof(req->host) - 1);
        req->host[sizeof(req->host) - 1] = '\0';
    } else {
        // Относительный URI (например, /index.html)
        snprintf(req->path, sizeof(req->path), "%s", raw_uri);

        // Ищем заголовок Host: в raw_headers
        char *host_hdr = strcasestr(req->raw_headers, "Host:");
        if (host_hdr) {
            char val[sizeof(req->host)];
            if (sscanf(host_hdr + 5, " %255[^\r\n]", val) == 1) {
                char *colon = strchr(val, ':');
                if (colon) {
                    *colon = '\0';
                    req->port = atoi(colon + 1);
                }
                strncpy(req->host, val, sizeof(req->host) - 1);
                req->host[sizeof(req->host) - 1] = '\0';
            }
        }
    }

    if (strlen(req->host) == 0) return -1;
    return 0;
}

char *build_upstream_request(const http_request_t *req) {
    size_t est_len = strlen(req->method) + strlen(req->path) + strlen(req->host) + 128;
    if (req->raw_headers) {
        est_len += strlen(req->raw_headers);
    }

    char *out = malloc(est_len);
    if (!out) return NULL;

    int offset = sprintf(out, "%s %s HTTP/1.0\r\nHost: %s\r\nConnection: close\r\n",
                         req->method, req->path, req->host);

    if (req->raw_headers) {
        // Построчно копируем заголовки, пропуская Host, Connection и Proxy-Connection
        char *copy = strdup(req->raw_headers);
        char *line = strtok(copy, "\r\n");
        while (line) {
            if (strncasecmp(line, "Host:", 5) != 0 &&
                strncasecmp(line, "Connection:", 11) != 0 &&
                strncasecmp(line, "Proxy-Connection:", 17) != 0) {
                offset += sprintf(out + offset, "%s\r\n", line);
            }
            line = strtok(NULL, "\r\n");
        }
        free(copy);
    }

    sprintf(out + offset, "\r\n");
    return out;
}

void free_http_request(http_request_t *req) {
    if (req->raw_headers) {
        free(req->raw_headers);
        req->raw_headers = NULL;
    }
}
