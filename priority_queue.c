#include "priority_queue.h"

typedef struct priority_queue {
    priority_item *heap;
    size_t capacity;
    size_t size;

    pthread_mutex_t mutex;
    pthread_cond_t not_full;
    pthread_cond_t not_empty;
} priority_queue;

#define PARENT(pos) (((size_t)pos - 1) >> 1)
#define LEFT(pos) (((size_t)pos << 1) + 1)
#define RIGHT(pos) (((size_t)pos << 1) + 2)
#define SWAP(heap, posx, posy) do { \
    priority_item tmp = (heap)[posx]; \
    (heap)[posx] = (heap)[posy]; \
    (heap)[posy] = tmp; \
} while (0)


static void heap_push(priority_queue *pq, const priority_item *item) {
    size_t pos = pq->size++;
    pq->heap[pos] = *item;
    while (true) {
        if (0 == pos)break;
        size_t ppos = PARENT(pos);
        if (pq->heap[ppos].priority >= pq->heap[pos].priority) break;
        SWAP(pq->heap, pos, ppos);
        pos = ppos;
    }
}


static priority_item heap_pop(priority_queue *pq) {
    size_t pos = 0;

    priority_item ret = pq->heap[pos];
    pq->size--;
    pq->heap[pos] = pq->heap[pq->size];

    while (true) {
        if (pq->size <= pos)break;

        size_t cpos = LEFT(pos);
        if (cpos >= pq->size) break;

        size_t rpos = RIGHT(pos);
        if (rpos < pq->size
            && pq->heap[cpos].priority < pq->heap[rpos].priority)
            cpos = rpos;

        if (pq->heap[pos].priority >= pq->heap[cpos].priority)
            break;

        SWAP(pq->heap, pos, cpos);
        pos = cpos;
    }
    return ret;
}


static void cleanup_handler(void *arg) {
    pthread_mutex_t *mutex = (pthread_mutex_t *) arg;
    PTHREAD_CHECK(pthread_mutex_unlock(mutex), "pthread_mutex_unlock");
}


priority_queue *priority_queue_init(size_t capacity) {
    if (0 == capacity) {
        fprintf(stderr, "Error: capacity must be positive\n");
        exit(EXIT_FAILURE);
    }

    priority_queue *pq = malloc(sizeof(priority_queue));
    if (NULL == pq)
        errExitEN(errno, "malloc priority_queue");

    pq->heap = malloc(capacity * sizeof(priority_item));
    if (NULL == pq->heap)
        errExitEN(errno, "malloc priority_queue->heap");

    pq->capacity = capacity;
    pq->size = 0;

    PTHREAD_CHECK(pthread_mutex_init(&pq->mutex, NULL), "pthread_mutex_init");
    PTHREAD_CHECK(pthread_cond_init(&pq->not_full, NULL), "pthread_cond_init not_full");
    PTHREAD_CHECK(pthread_cond_init(&pq->not_empty, NULL), "pthread_cond_init not_empty");

    return pq;
}


void priority_queue_destroy(priority_queue *pq) {
    PTHREAD_CHECK(pthread_cond_destroy(&pq->not_empty), "pthread_cond_destroy");
    PTHREAD_CHECK(pthread_cond_destroy(&pq->not_full), "pthread_cond_destroy");
    PTHREAD_CHECK(pthread_mutex_destroy(&pq->mutex), "pthread_mutex_destroy");

    free(pq->heap);
    free(pq);
}


void priority_queue_enqueue(priority_queue *pq, const priority_item *items, size_t count) {
    size_t written = 0;

    while (written < count) {
        PTHREAD_CHECK(pthread_mutex_lock(&pq->mutex), "pthread_mutex_lock");
        pthread_cleanup_push(cleanup_handler, &pq->mutex)
            size_t available;
            while (0 == (available = pq->capacity - pq->size)) {
                PTHREAD_CHECK(pthread_cond_wait(&pq->not_full, &pq->mutex), "pthread_cond_wait");
            }

            size_t to_write = MIN(available, count - written);
            for (size_t i = 0; i < to_write; ++i) {
                heap_push(pq, &items[written + i]);
            }
            written += to_write;

            PTHREAD_CHECK(pthread_cond_signal(&pq->not_empty), "pthread_cond_signal");
        pthread_cleanup_pop(1);
    }
}


void priority_queue_dequeue(priority_queue *pq, priority_item *items, size_t count) {
    size_t read = 0;

    while (read < count) {
        PTHREAD_CHECK(pthread_mutex_lock(&pq->mutex), "pthread_mutex_lock");
        pthread_cleanup_push(cleanup_handler, &pq->mutex)
            size_t available;
            while (0 == (available = pq->size)) {
                PTHREAD_CHECK(pthread_cond_wait(&pq->not_empty, &pq->mutex), "pthread_cond_wait");
            }

            size_t to_read = MIN(available, count - read);
            for (size_t i = 0; i < to_read; ++i) {
                items[read + i] = heap_pop(pq);
            }
            read += to_read;

            PTHREAD_CHECK(pthread_cond_signal(&pq->not_full), "pthread_cond_signal");
        pthread_cleanup_pop(1);
    }
}


size_t priority_queue_size(priority_queue *pq) {
    size_t size;
    PTHREAD_CHECK(pthread_mutex_lock(&pq->mutex), "pthread_mutex_lock");
    pthread_cleanup_push(cleanup_handler, &pq->mutex)
        size = pq->size;
    pthread_cleanup_pop(1);

    return size;
}
