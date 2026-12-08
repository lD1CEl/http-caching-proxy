CC = gcc
CFLAGS = -std=c11 -Wall -Wextra -pthread -O2 -MMD -MP
ASAN_FLAGS = -std=c11 -Wall -Wextra -pthread -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer
TSAN_FLAGS = -std=c11 -Wall -Wextra -pthread -O1 -g -fsanitize=thread

TARGET = proxy
TEST_CACHE = test_cache
TEST_PARSER = test_parser

SRCS = proxy.c http_parser.c cache.c
OBJS = $(SRCS:.c=.o)
DEPS = $(OBJS:.o=.d) test_cache.d test_parser.d

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^

$(TEST_CACHE): test_cache.o cache.o
	$(CC) $(CFLAGS) -o $@ $^

$(TEST_PARSER): test_parser.o http_parser.o
	$(CC) $(CFLAGS) -o $@ $^

%.o: %.c
	$(CC) $(CFLAGS) -c $< -o $@

test: $(TARGET) $(TEST_CACHE) $(TEST_PARSER)
	./$(TEST_CACHE)
	./$(TEST_PARSER)
	python3 test_integration.py ./$(TARGET)

asan:
	$(CC) $(ASAN_FLAGS) -o proxy_asan $(SRCS)
	$(CC) $(ASAN_FLAGS) -o test_cache_asan test_cache.c cache.c
	$(CC) $(ASAN_FLAGS) -o test_parser_asan test_parser.c http_parser.c
	./test_cache_asan
	./test_parser_asan
	python3 test_integration.py ./proxy_asan

tsan:
	$(CC) $(TSAN_FLAGS) -o proxy_tsan $(SRCS)
	$(CC) $(TSAN_FLAGS) -o test_cache_tsan test_cache.c cache.c
	$(CC) $(TSAN_FLAGS) -o test_parser_tsan test_parser.c http_parser.c
	setarch $$(uname -m) -R ./test_cache_tsan
	setarch $$(uname -m) -R ./test_parser_tsan
	setarch $$(uname -m) -R python3 test_integration.py ./proxy_tsan

clean:
	rm -f $(OBJS) $(DEPS) test_cache.o test_parser.o $(TARGET) $(TEST_CACHE) $(TEST_PARSER) proxy_asan test_cache_asan test_parser_asan proxy_tsan test_cache_tsan test_parser_tsan

-include $(DEPS)

.PHONY: all test asan tsan clean
