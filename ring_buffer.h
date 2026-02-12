#pragma once

#include <errno.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>

#include "util.h"

typedef struct ring_buffer ring_buffer;

ring_buffer *ring_buffer_init(size_t capacity, size_t element_size);
void ring_buffer_destroy(ring_buffer *rb);

void ring_buffer_enqueue(ring_buffer *rb, const void *items, size_t count);
void ring_buffer_dequeue(ring_buffer *rb, void *items, size_t count);

size_t ring_buffer_size(ring_buffer *rb);
