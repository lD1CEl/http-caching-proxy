CC = gcc
CFLAGS = -Wall -Wextra -pthread -O2
ASAN_FLAGS = -Wall -Wextra -pthread -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer
TSAN_FLAGS = -Wall -Wextra -pthread -O1 -g -fsanitize=thread

TARGET = proxy
TEST_TARGET = test_cache

SRCS = proxy.c http_parser.c cache.c
OBJS = $(SRCS:.c=.o)

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^

$(TEST_TARGET): test_cache.o cache.o
	$(CC) $(CFLAGS) -o $@ $^

%.o: %.c
	$(CC) $(CFLAGS) -c $< -o $@

test: $(TARGET) $(TEST_TARGET)
	./$(TEST_TARGET)
	python3 test_integration.py ./$(TARGET)

asan:
	$(CC) $(ASAN_FLAGS) -o proxy_asan $(SRCS)
	$(CC) $(ASAN_FLAGS) -o test_cache_asan test_cache.c cache.c
	./test_cache_asan
	python3 test_integration.py ./proxy_asan

tsan:
	$(CC) $(TSAN_FLAGS) -o proxy_tsan $(SRCS)
	$(CC) $(TSAN_FLAGS) -o test_cache_tsan test_cache.c cache.c
	setarch $$(uname -m) -R ./test_cache_tsan
	setarch $$(uname -m) -R python3 test_integration.py ./proxy_tsan

clean:
	rm -f $(OBJS) test_cache.o $(TARGET) $(TEST_TARGET) proxy_asan test_cache_asan proxy_tsan test_cache_tsan

.PHONY: all test asan tsan clean
