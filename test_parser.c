#define _POSIX_C_SOURCE 200809L
#include "http_parser.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static void test_standard_url_and_host_lowercase(void) {
    printf("[Parser Test 1] Standard URL & host normalization...\n");
    const char *raw =
        "GET http://Example.COM/index.html HTTP/1.0\r\n"
        "User-Agent: TestClient\r\n"
        "Proxy-Connection: keep-alive\r\n"
        "\r\n";

    http_request_t req;
    assert(parse_http_request(raw, strlen(raw), &req) == 0);
    assert(strcmp(req.method, "GET") == 0);
    assert(strcmp(req.host, "example.com") == 0);
    assert(req.port == 80);
    assert(strcmp(req.path, "/index.html") == 0);

    char *up = build_upstream_request(&req);
    assert(up != NULL);
    assert(strstr(up, "GET /index.html HTTP/1.0\r\n") == up);
    assert(strstr(up, "Host: example.com\r\n") != NULL);
    assert(strstr(up, "Host: example.com:80\r\n") == NULL);
    assert(strstr(up, "Connection: close\r\n") != NULL);
    assert(strstr(up, "Proxy-Connection:") == NULL);
    assert(strstr(up, "User-Agent: TestClient\r\n") != NULL);

    free(up);
    free_http_request(&req);
    printf("  PASS\n");
}

static void test_non_default_port_and_query(void) {
    printf("[Parser Test 2] Non-default port & query without slash...\n");
    const char *raw =
        "GET http://Example.Org:8080/api?x=1 HTTP/1.0\r\n"
        "Host: Example.Org:8080\r\n"
        "\r\n";

    http_request_t req;
    assert(parse_http_request(raw, strlen(raw), &req) == 0);
    assert(strcmp(req.host, "example.org") == 0);
    assert(req.port == 8080);
    assert(strcmp(req.path, "/api?x=1") == 0);

    char *up = build_upstream_request(&req);
    assert(up != NULL);
    assert(strstr(up, "Host: example.org:8080\r\n") != NULL);
    free(up);
    free_http_request(&req);

    // Query without slash: http://example.com?a=1 -> /?a=1
    const char *raw_q = "GET http://example.com?a=1 HTTP/1.0\r\n\r\n";
    assert(parse_http_request(raw_q, strlen(raw_q), &req) == 0);
    assert(strcmp(req.host, "example.com") == 0);
    assert(strcmp(req.path, "/?a=1") == 0);
    free_http_request(&req);
    printf("  PASS\n");
}

static void test_relative_uri_and_x_host_header(void) {
    printf("[Parser Test 3] Relative URI ignores X-Host and trims Host...\n");
    const char *raw =
        "GET /page HTTP/1.0\r\n"
        "X-Host: evil.com\r\n"
        "Host: Good.COM:8081  \t \r\n"
        "\r\n";

    http_request_t req;
    assert(parse_http_request(raw, strlen(raw), &req) == 0);
    assert(strcmp(req.host, "good.com") == 0);
    assert(req.port == 8081);
    assert(strcmp(req.path, "/page") == 0);
    free_http_request(&req);
    printf("  PASS\n");
}

static void test_invalid_requests_no_leaks(void) {
    printf("[Parser Test 4] Reject invalid requests cleanly without leaks...\n");
    const char *bad_cases[] = {
        "GET / HTTP/1.0\r\n\r\n",                         // missing Host
        "GET http://example.com:abc/ HTTP/1.0\r\n\r\n",   // non-numeric port
        "GET http://example.com:99999/ HTTP/1.0\r\n\r\n", // port out of range
        "GET http://example.com:0/ HTTP/1.0\r\n\r\n",     // port 0
        "GET / HTTP/1.0\r\nHost: a.com:xyz\r\n\r\n",      // invalid port in Host
        "GET https://example.com/ HTTP/1.0\r\n\r\n",      // unsupported scheme
        "GET http://example.com/ HTTP/1.0 EXTRA\r\n\r\n", // extra token
        "GET http://example.com/ FTP/1.0\r\n\r\n"         // bad version
    };

    http_request_t req;
    for (size_t i = 0; i < sizeof(bad_cases) / sizeof(bad_cases[0]); i++) {
        assert(parse_http_request(bad_cases[i], strlen(bad_cases[i]), &req) == -1);
        assert(req.raw_headers == NULL);
    }

    assert(parse_port_str("80", &(int){0}) == 0);
    assert(parse_port_str("80abc", &(int){0}) == -1);
    assert(parse_port_str("-1", &(int){0}) == -1);
    assert(parse_port_str("65536", &(int){0}) == -1);
    printf("  PASS\n");
}

static void test_many_bare_lf_headers_and_read_truncation(void) {
    printf("[Parser Test 5] Many bare-LF headers & read_http_request trailing trim...\n");
    int sv[2];
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);

    const char *wire =
        "GET http://example.com/test HTTP/1.0\r\n"
        "Host: example.com\r\n"
        "X-One: 1\r\n\r\n"
        "TRAILING_GARBAGE_SHOULD_NOT_BE_INCLUDED";
    assert(write(sv[0], wire, strlen(wire)) == (ssize_t)strlen(wire));
    shutdown(sv[0], SHUT_WR);

    char *out_buf = NULL;
    size_t out_len = 0;
    assert(read_http_request(sv[1], &out_buf, &out_len) == 0);
    assert(strstr(out_buf, "TRAILING_GARBAGE") == NULL);
    assert(out_len >= 4 && strcmp(out_buf + out_len - 4, "\r\n\r\n") == 0);
    free(out_buf);
    close(sv[0]);
    close(sv[1]);

    // 200 bare-\n lines (>128) must not overflow build_upstream_request
    char big_hdrs[4096];
    size_t pos = 0;
    for (int i = 0; i < 200; i++) {
        int n = snprintf(big_hdrs + pos, sizeof(big_hdrs) - pos, "X-H%d: v\n", i);
        assert(n > 0);
        pos += (size_t)n;
    }
    snprintf(big_hdrs + pos, sizeof(big_hdrs) - pos, "\r\n");

    http_request_t req;
    memset(&req, 0, sizeof(req));
    strcpy(req.method, "GET");
    strcpy(req.host, "example.com");
    req.port = 80;
    strcpy(req.path, "/");
    strcpy(req.version, "HTTP/1.0");
    req.raw_headers = strdup(big_hdrs);

    char *up = build_upstream_request(&req);
    assert(up != NULL);
    assert(strstr(up, "X-H199: v\r\n") != NULL);
    free(up);
    free_http_request(&req);
    printf("  PASS\n");
}

int main(void) {
    test_standard_url_and_host_lowercase();
    test_non_default_port_and_query();
    test_relative_uri_and_x_host_header();
    test_invalid_requests_no_leaks();
    test_many_bare_lf_headers_and_read_truncation();
    printf("All parser tests PASSED!\n");
    return 0;
}
