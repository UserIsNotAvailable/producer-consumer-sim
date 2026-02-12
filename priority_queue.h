#pragma once

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>

#include "util.h"
#include "error_handler.h"

typedef struct priority_queue priority_queue;

typedef struct priority_item {
    void *data;
    u_int64_t priority;
} priority_item;

priority_queue *priority_queue_init(size_t capacity);

void priority_queue_destroy(priority_queue *pq);

void priority_queue_enqueue(priority_queue *pq, const priority_item *items, size_t count);

void priority_queue_dequeue(priority_queue *pq, priority_item *items, size_t count);

size_t priority_queue_size(priority_queue *pq);
