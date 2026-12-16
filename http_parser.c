#define _POSIX_C_SOURCE 200809L
#include "http_parser.h"
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>

#define MAX_HEADER_SIZE (64 * 1024)
#define CHUNK_SIZE 1024

int parse_port_str(const char *s, int *out_port) {
    if (!s || !out_port || !isdigit((unsigned char)s[0])) {
        return -1;
    }
    errno = 0;
    char *end = NULL;
    long val = strtol(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0' || val < 1 || val > 65535) {
        return -1;
    }
    *out_port = (int)val;
    return 0;
}

const char *find_http_header(const char *headers, const char *name) {
    if (!headers || !name) return NULL;
    size_t name_len = strlen(name);
    if (name_len == 0) return NULL;

    const char *p = headers;
    while (*p != '\0') {
        if (*p == '\r' || *p == '\n') {
            break; // пустая строка — конец заголовков
        }
        const char *nl = strchr(p, '\n');
        size_t line_len = nl ? (size_t)(nl - p) : strlen(p);
        if (line_len > 0 && p[line_len - 1] == '\r') {
            line_len--;
        }
        if (line_len > name_len &&
            strncasecmp(p, name, name_len) == 0 &&
            p[name_len] == ':') {
            const char *val = p + name_len + 1;
            const char *line_end = p + line_len;
            while (val < line_end && (*val == ' ' || *val == '\t')) {
                val++;
            }
            return val;
        }
        if (!nl) break;
        p = nl + 1;
    }
    return NULL;
}

int read_http_request(int fd, char **out_buf, size_t *out_len) {
    if (!out_buf || !out_len) return -1;

    size_t capacity = CHUNK_SIZE * 2;
    size_t total = 0;
    char *buf = malloc(capacity);
    if (!buf) return -1;

    while (1) {
        if (total + CHUNK_SIZE + 1 > capacity) {
            capacity *= 2;
            if (capacity > MAX_HEADER_SIZE) {
                free(buf);
                return -1;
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

        total += (size_t)n;
        buf[total] = '\0';

        // Ищем конец заголовков: \r\n\r\n и отсекаем лишний хвост
        char *end = strstr(buf, "\r\n\r\n");
        if (end) {
            size_t hdr_len = (size_t)(end - buf) + 4;
            buf[hdr_len] = '\0';
            *out_buf = buf;
            *out_len = hdr_len;
            return 0;
        }
    }
}

static int extract_token(const char **cursor, char *dst, size_t dst_size) {
    const char *p = *cursor;
    while (*p == ' ' || *p == '\t') {
        p++;
    }
    if (*p == '\0') return -1;

    const char *start = p;
    while (*p != '\0' && *p != ' ' && *p != '\t') {
        p++;
    }
    size_t tok_len = (size_t)(p - start);
    if (tok_len == 0 || tok_len >= dst_size) {
        return -1;
    }
    memcpy(dst, start, tok_len);
    dst[tok_len] = '\0';
    *cursor = p;
    return 0;
}

int parse_http_request(const char *buf, size_t len, http_request_t *req) {
    (void)len;
    if (!buf || !req) return -1;

    memset(req, 0, sizeof(*req));
    req->port = 80;

    // Ищем конец первой строки (request line)
    const char *line_end = strstr(buf, "\r\n");
    if (!line_end) return -1;

    size_t line_len = (size_t)(line_end - buf);
    char line[4096];
    if (line_len == 0 || line_len >= sizeof(line)) return -1;
    memcpy(line, buf, line_len);
    line[line_len] = '\0';

    char raw_uri[2048];
    const char *cursor = line;
    if (extract_token(&cursor, req->method, sizeof(req->method)) != 0 ||
        extract_token(&cursor, raw_uri, sizeof(raw_uri)) != 0 ||
        extract_token(&cursor, req->version, sizeof(req->version)) != 0) {
        return -1;
    }
    while (*cursor == ' ' || *cursor == '\t') {
        cursor++;
    }
    if (*cursor != '\0') {
        return -1; // лишние токены в первой строке
    }
    if (strncmp(req->version, "HTTP/", 5) != 0) {
        return -1;
    }

    // Сохраняем заголовки (всё, что после первой строки)
    const char *headers_start = line_end + 2;
    req->raw_headers = strdup(headers_start);
    if (!req->raw_headers) goto fail;

    // Разбираем URI
    const char *p = raw_uri;
    if (strncasecmp(p, "http://", 7) == 0) {
        p += 7; // Пропускаем http://

        const char *slash = strchr(p, '/');
        const char *question = strchr(p, '?');
        const char *host_end = slash;
        if (!host_end || (question && question < host_end)) {
            host_end = question;
        }

        char hostport[sizeof(req->host) + 6];
        if (host_end) {
            size_t hp_len = (size_t)(host_end - p);
            if (hp_len == 0 || hp_len >= sizeof(hostport)) goto fail;
            memcpy(hostport, p, hp_len);
            hostport[hp_len] = '\0';

            int written;
            if (*host_end == '?') {
                written = snprintf(req->path, sizeof(req->path), "/%s", host_end);
            } else {
                written = snprintf(req->path, sizeof(req->path), "%s", host_end);
            }
            if (written < 0 || (size_t)written >= sizeof(req->path)) goto fail;
        } else {
            size_t hp_len = strlen(p);
            if (hp_len == 0 || hp_len >= sizeof(hostport)) goto fail;
            memcpy(hostport, p, hp_len + 1);
            snprintf(req->path, sizeof(req->path), "/");
        }

        char *colon = strchr(hostport, ':');
        if (colon) {
            *colon = '\0';
            if (parse_port_str(colon + 1, &req->port) != 0) goto fail;
        }
        if (strlen(hostport) == 0 || strlen(hostport) >= sizeof(req->host)) goto fail;
        memcpy(req->host, hostport, strlen(hostport) + 1);
    } else if (raw_uri[0] == '/') {
        size_t path_len = strlen(raw_uri);
        if (path_len >= sizeof(req->path)) goto fail;
        memcpy(req->path, raw_uri, path_len + 1);

        const char *hval = find_http_header(req->raw_headers, "Host");
        if (!hval) goto fail;

        const char *hend = hval;
        while (*hend != '\0' && *hend != '\r' && *hend != '\n') {
            hend++;
        }
        while (hend > hval && (hend[-1] == ' ' || hend[-1] == '\t')) {
            hend--;
        }
        char hostport[sizeof(req->host) + 6];
        size_t hlen = (size_t)(hend - hval);
        if (hlen == 0 || hlen >= sizeof(hostport)) goto fail;

        memcpy(hostport, hval, hlen);
        hostport[hlen] = '\0';

        char *colon = strchr(hostport, ':');
        if (colon) {
            *colon = '\0';
            if (parse_port_str(colon + 1, &req->port) != 0) goto fail;
        }
        if (strlen(hostport) == 0 || strlen(hostport) >= sizeof(req->host)) goto fail;
        memcpy(req->host, hostport, strlen(hostport) + 1);
    } else {
        // Неподдерживаемая схема (https:// и т.п.) или невалидный URI
        goto fail;
    }

    if (req->host[0] == '\0') goto fail;

    // Нормализуем имя хоста в нижний регистр (RFC 1945/3986)
    for (size_t i = 0; req->host[i] != '\0'; i++) {
        req->host[i] = (char)tolower((unsigned char)req->host[i]);
    }
    return 0;

fail:
    free_http_request(req);
    return -1;
}

typedef struct {
    char *data;
    size_t len;
    size_t cap;
} str_builder_t;

static int sb_ensure(str_builder_t *sb, size_t extra) {
    if (extra > SIZE_MAX - sb->len - 1) return -1;
    size_t needed = sb->len + extra + 1;
    if (needed <= sb->cap) return 0;

    size_t new_cap = sb->cap ? sb->cap : 512;
    while (new_cap < needed) {
        if (new_cap > SIZE_MAX / 2) {
            new_cap = needed;
            break;
        }
        new_cap *= 2;
    }
    char *new_data = realloc(sb->data, new_cap);
    if (!new_data) return -1;
    sb->data = new_data;
    sb->cap = new_cap;
    return 0;
}

static int sb_append_fmt(str_builder_t *sb, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    int needed = vsnprintf(NULL, 0, fmt, ap);
    va_end(ap);
    if (needed < 0) return -1;

    if (sb_ensure(sb, (size_t)needed) != 0) return -1;

    va_start(ap, fmt);
    vsnprintf(sb->data + sb->len, sb->cap - sb->len, fmt, ap);
    va_end(ap);
    sb->len += (size_t)needed;
    return 0;
}

char *build_upstream_request(const http_request_t *req) {
    if (!req) return NULL;

    str_builder_t sb = {NULL, 0, 0};
    if (sb_append_fmt(&sb, "%s %s HTTP/1.0\r\n", req->method, req->path) != 0) {
        free(sb.data);
        return NULL;
    }

    int host_rc;
    if (req->port != 80) {
        host_rc = sb_append_fmt(&sb, "Host: %s:%d\r\n", req->host, req->port);
    } else {
        host_rc = sb_append_fmt(&sb, "Host: %s\r\n", req->host);
    }
    if (host_rc != 0 || sb_append_fmt(&sb, "Connection: close\r\n") != 0) {
        free(sb.data);
        return NULL;
    }

    if (req->raw_headers) {
        const char *p = req->raw_headers;
        while (*p != '\0') {
            const char *nl = strchr(p, '\n');
            size_t line_len = nl ? (size_t)(nl - p) : strlen(p);
            if (line_len > 0 && p[line_len - 1] == '\r') {
                line_len--;
            }
            if (line_len == 0) {
                break; // пустая строка завершает блок заголовков
            }

            int skip = (line_len >= 5 && strncasecmp(p, "Host:", 5) == 0) ||
                       (line_len >= 11 && strncasecmp(p, "Connection:", 11) == 0) ||
                       (line_len >= 17 && strncasecmp(p, "Proxy-Connection:", 17) == 0);

            if (!skip) {
                if (sb_append_fmt(&sb, "%.*s\r\n", (int)line_len, p) != 0) {
                    free(sb.data);
                    return NULL;
                }
            }
            if (!nl) break;
            p = nl + 1;
        }
    }

    if (sb_append_fmt(&sb, "\r\n") != 0) {
        free(sb.data);
        return NULL;
    }
    return sb.data;
}

void free_http_request(http_request_t *req) {
    if (req && req->raw_headers) {
        free(req->raw_headers);
        req->raw_headers = NULL;
    }
}
