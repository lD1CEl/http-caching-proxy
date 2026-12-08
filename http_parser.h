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

// Строгий парсер номера порта (1..65535), без лишних символов
int parse_port_str(const char *s, int *out_port);

// Поиск значения HTTP-заголовка строго по началу строки (без учёта регистра)
const char *find_http_header(const char *headers, const char *name);

// Читает из сокета fd строго до конца заголовков \r\n\r\n
int read_http_request(int fd, char **out_buf, size_t *out_len);

// Парсит строку запроса и извлекает метод, хост, порт, путь и версию
int parse_http_request(const char *buf, size_t len, http_request_t *req);

// Формирует потокобезопасный HTTP/1.0 запрос для отправки на целевой сервер
char *build_upstream_request(const http_request_t *req);

void free_http_request(http_request_t *req);

#endif
