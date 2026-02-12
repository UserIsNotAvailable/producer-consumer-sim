#include "error_handler.h"
#include "ring_buffer.h"

typedef struct ring_buffer {
    char *buf;
    size_t capacity;
    size_t element_size;

    size_t head;
    size_t tail;

    pthread_mutex_t mutex;
    pthread_cond_t not_full;
    pthread_cond_t not_empty;
} ring_buffer;

static size_t rb_size(const ring_buffer *rb) {
    return rb->head - rb->tail;
}

static void cleanup_handler(void *arg) {
    pthread_mutex_t *mutex = (pthread_mutex_t *) arg;
    PTHREAD_CHECK(pthread_mutex_unlock(mutex), "pthread_mutex_unlock") ;
}

ring_buffer *ring_buffer_init(const size_t capacity, const size_t element_size) {
    if (0 == capacity || 0 != (capacity & (capacity - 1))) {
        fprintf(stderr, "Error: capacity must be a power of 2 (got %zu)\n", capacity);
        exit(EXIT_FAILURE);
    }

    ring_buffer *rb = malloc(sizeof(ring_buffer));
    if (NULL == rb)
        errExitEN(errno, "malloc ring_buffer");

    rb->buf = malloc(capacity * element_size);
    if (NULL == rb->buf)
        errExitEN(errno, "malloc ring_buffer->buf");

    rb->capacity = capacity;
    rb->element_size = element_size;
    rb->head = rb->tail = 0;

    PTHREAD_CHECK(pthread_mutex_init(&rb->mutex, NULL), "pthread_mutex_init");
    PTHREAD_CHECK(pthread_cond_init(&rb->not_full, NULL), "pthread_cond_init not_full");
    PTHREAD_CHECK(pthread_cond_init(&rb->not_empty, NULL), "pthread_cond_init not_empty");

    return rb;
}


void ring_buffer_destroy(ring_buffer *rb) {
    PTHREAD_CHECK(pthread_cond_destroy(&rb->not_empty), "pthread_cond_destroy");
    PTHREAD_CHECK(pthread_cond_destroy(&rb->not_full), "pthread_cond_destroy");
    PTHREAD_CHECK(pthread_mutex_destroy(&rb->mutex), "pthread_mutex_destroy");

    free(rb->buf);
    free(rb);
}


void ring_buffer_enqueue(ring_buffer *rb, const void *items, size_t count) {
    size_t written = 0;

    while (written < count) {
        PTHREAD_CHECK(pthread_mutex_lock(&rb->mutex), "pthread_mutex_lock");
        pthread_cleanup_push(cleanup_handler, &rb->mutex)
            size_t available;
            while (0 == (available = rb->capacity - rb_size(rb))) {
                PTHREAD_CHECK(pthread_cond_wait(&rb->not_full, &rb->mutex), "pthread_cond_wait");
            }

            size_t to_write = MIN(available, count - written);
            size_t mask = rb->capacity - 1;
            size_t start = rb->head & mask;
            size_t end = (rb->head + to_write - 1) & mask;

            if (start <= end) {
                // Contiguous write
                memcpy(rb->buf + start * rb->element_size,
                       ((char *) items) + written * rb->element_size,
                       to_write * rb->element_size);
            } else {
                // Wraparound: split into two parts
                size_t first = rb->capacity - start;
                size_t second = to_write - first;

                memcpy(rb->buf + start * rb->element_size,
                       ((char *) items) + written * rb->element_size,
                       first * rb->element_size);
                memcpy(rb->buf,
                       ((char *) items) + (written + first) * rb->element_size,
                       second * rb->element_size);
            }

            rb->head += to_write;
            written += to_write;

            PTHREAD_CHECK(pthread_cond_signal(&rb->not_empty), "pthread_cond_signal");
        pthread_cleanup_pop(1);
    }
}


void ring_buffer_dequeue(ring_buffer *rb, void *items, const size_t count) {
    size_t read = 0;

    while (read < count) {
        PTHREAD_CHECK(pthread_mutex_lock(&rb->mutex), "pthread_mutex_lock");
        pthread_cleanup_push(cleanup_handler, &rb->mutex)
            size_t available;
            while (0 == (available = rb_size(rb))) {
                PTHREAD_CHECK(pthread_cond_wait(&rb->not_empty, &rb->mutex), "pthread_cond_wait");
            }

            size_t to_read = MIN(available, count - read);
            size_t mask = rb->capacity - 1;
            size_t start = rb->tail & mask;
            size_t end = (rb->tail + to_read - 1) & mask;

            if (start <= end) {
                // Contiguous read
                memcpy(((char *) items) + read * rb->element_size,
                       rb->buf + start * rb->element_size,
                       to_read * rb->element_size);
            } else {
                // Wraparound: split into two parts
                size_t first = rb->capacity - start;
                size_t second = to_read - first;

                memcpy(((char *) items) + read * rb->element_size,
                       rb->buf + start * rb->element_size,
                       first * rb->element_size);
                memcpy(((char *) items) + (read + first) * rb->element_size,
                       rb->buf,
                       second * rb->element_size);
            }

            rb->tail += to_read;
            read += to_read;

            PTHREAD_CHECK(pthread_cond_signal(&rb->not_full), "pthread_cond_signal");
        pthread_cleanup_pop(1);
    }
}


size_t ring_buffer_size(ring_buffer *rb) {
    size_t size;
    PTHREAD_CHECK(pthread_mutex_lock(&rb->mutex), "pthread_mutex_lock");
    pthread_cleanup_push(cleanup_handler, &rb->mutex)
        size = rb_size(rb);
    pthread_cleanup_pop(1);

    return size;
}
