CC ?= gcc
CFLAGS ?= -std=c11 -O0 -g -Wall -Wextra -Wpedantic
LDLIBS ?= -pthread

TARGETS := producer_consumer reader_writer

.PHONY: all clean

all: $(TARGETS)

producer_consumer: producer_consumer.c
	$(CC) $(CFLAGS) $< -o $@ $(LDLIBS)

reader_writer: reader_writer.c
	$(CC) $(CFLAGS) $< -o $@ $(LDLIBS)

clean:
	rm -f $(TARGETS)
