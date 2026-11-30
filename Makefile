CC = gcc
CFLAGS = -Wall -Wextra -pthread -O2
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

test: $(TEST_TARGET)
	./$(TEST_TARGET)

clean:
	rm -f $(OBJS) test_cache.o $(TARGET) $(TEST_TARGET)

.PHONY: all test clean
