#ifndef HTTP_PARSER_H
#define HTTP_PARSER_H

#include <stddef.h>

typedef struct {
    char method[16];
    char host[256];
    int port;
    char path[2048];
    char version[16];
    char *raw_headers;
} http_request_t;

// Читает из сокета fd до конца заголовков \r\n\r\n
int read_http_request(int fd, char **out_buf, size_t *out_len);

// Парсит строку запроса и извлекает хост, порт, путь
int parse_http_request(const char *buf, size_t len, http_request_t *req);

// Формирует запрос для отправки на целевой сервер
char *build_upstream_request(const http_request_t *req);

void free_http_request(http_request_t *req);

#endif
