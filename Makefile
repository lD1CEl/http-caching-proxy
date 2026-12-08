CC = gcc
CFLAGS = -std=c11 -Wall -Wextra -pthread -O2

TARGET = proxy
SRCS = proxy.c http_parser.c cache.c
OBJS = $(SRCS:.c=.o)

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CC) $(CFLAGS) -o $@ $^

%.o: %.c http_parser.h cache.h
	$(CC) $(CFLAGS) -c $< -o $@

clean:
	rm -f $(OBJS) $(TARGET)

.PHONY: all clean
