#include <assert.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

#include "error_handler.h"
#include "priority_queue.h"


#define LOCAL_BUFFER_CAPACITY 8

typedef struct {
    int id;
    int items;
    priority_queue *pq;
    double *elapsed;
} thread_ctx;

typedef struct {
    priority_item *data;
    size_t capacity;
    size_t size;
} local_buffer;

typedef struct {
    struct timespec start;
    double *elapsed;
} cleanup_ctx;

typedef struct {
    int total_items;
    int items_per_prod;
    int capacity;

    int nproducers;
    pthread_t *prod_tids;
    double *prod_times;

    int nconsumers;
    pthread_t *cons_tids;
    double *cons_times;
} signal_ctx;


static pthread_key_t tsd_key;
static pthread_barrier_t start_barrier;
static pthread_barrier_t end_barrier;

static _Atomic bool running = true;
static _Atomic int produced = 0;
static _Atomic int consumed = 0;

static double elapsed(const struct timespec *start, const struct timespec *end) {
    return (end->tv_sec - start->tv_sec) + (end->tv_nsec - start->tv_nsec) / 1e9;
}

static void init_signal_mask(sigset_t *mask) {
    assert(0 == sigemptyset(mask));
    assert(0 == sigaddset(mask, SIGINT));
    assert(0 == sigaddset(mask, SIGQUIT));
}

static void tsd_destructor(void *arg) {
    local_buffer *lb = (local_buffer *) arg;
    free(lb->data);
    free(lb);
}

static local_buffer *get_local_buffer(void) {
    local_buffer *lb = pthread_getspecific(tsd_key);
    if (NULL == lb) {
        lb = malloc(sizeof(local_buffer));
        if (NULL == lb)
            errExitEN(errno, "malloc local_buffer");

        lb->data = malloc(LOCAL_BUFFER_CAPACITY * sizeof(priority_item));
        if (NULL == lb->data)
            errExitEN(errno, "malloc local_buffer->data");

        lb->capacity = LOCAL_BUFFER_CAPACITY;
        lb->size = 0;

        PTHREAD_CHECK(pthread_setspecific(tsd_key, lb), "pthread_setspecific");
    }
    return lb;
}

static void cleanup_handler(void *arg) {
    cleanup_ctx *ctx = (cleanup_ctx *) arg;
    struct timespec end;
    clock_gettime(CLOCK_MONOTONIC, &end);
    *ctx->elapsed = elapsed(&ctx->start, &end);
    PTHREAD_CHECK(pthread_barrier_wait(&end_barrier), "pthread_barrier_wait");
}

static void *producer(void *arg) {
    thread_ctx *ctx = (thread_ctx *) arg;
    int id = ctx->id;
    int items = ctx->items;
    priority_queue *pq = ctx->pq;
    double *elapsed_ptr = ctx->elapsed;
    free(ctx);

    cleanup_ctx cleanup = {.elapsed = elapsed_ptr};

    pthread_cleanup_push(cleanup_handler, &cleanup)
        unsigned int seed = (unsigned int) time(NULL) ^ (unsigned int) pthread_self();
        local_buffer *lb = get_local_buffer();

        PTHREAD_CHECK(pthread_barrier_wait(&start_barrier), "pthread_barrier_wait");
        clock_gettime(CLOCK_MONOTONIC, &cleanup.start);

        for (int i = 0; i < items; ++i) {
            int data = id * items + i + 1;
            // Priority: use data value as priority (higher value = higher priority)
            lb->data[lb->size].data = NULL;
            lb->data[lb->size].priority = data;
            lb->size++;
            produced++;
            printf("[producer %2d] produce: data=%d priority=%d\n", id, data, data);

            if (lb->size == lb->capacity) {
                priority_queue_enqueue(pq, lb->data, lb->size);
                printf("[producer %2d] flush: %zu items\n", id, lb->size);
                lb->size = 0;
            }

            // usleep((rand_r(&seed) % 10 + 5) * 1000);
        }

        if (lb->size > 0) {
            priority_queue_enqueue(pq, lb->data, lb->size);
            printf("[producer %2d] flush: %zu items\n", id, lb->size);
            lb->size = 0;
        }
    pthread_cleanup_pop(1);
    return NULL;
}

static void *consumer(void *arg) {
    thread_ctx *ctx = (thread_ctx *) arg;
    int id = ctx->id;
    int items = ctx->items;
    priority_queue *pq = ctx->pq;
    double *elapsed_ptr = ctx->elapsed;
    free(ctx);

    cleanup_ctx cleanup = {.elapsed = elapsed_ptr};

    pthread_cleanup_push(cleanup_handler, &cleanup)
        unsigned int seed = (unsigned int) time(NULL) ^ (unsigned int) pthread_self();
        local_buffer *lb = get_local_buffer();

        PTHREAD_CHECK(pthread_barrier_wait(&start_barrier), "pthread_barrier_wait");
        clock_gettime(CLOCK_MONOTONIC, &cleanup.start);

        for (int i = 0; i < items; ++i) {
            if (0 == lb->size) {
                size_t fetch_count = (items - i < lb->capacity) ? (items - i) : lb->capacity;
                priority_queue_dequeue(pq, lb->data, fetch_count);
                printf("\t[consumer %2d] fetch: %zu items\n", id, fetch_count);
                lb->size = fetch_count;
            }

            priority_item item = lb->data[--lb->size];
            printf("\t[consumer %2d] consume: priority=%lu\n", id, item.priority);
            consumed++;
            // usleep((rand_r(&seed) % 10 + 5) * 1000);
        }
    pthread_cleanup_pop(1);
    return NULL;
}

static void print_report(const signal_ctx *ctx, const double total_time) {
    printf("\n========== Performance Report ==========\n");
    printf("Configuration: %dP %dC, items/producer=%d, capacity=%d\n",
           ctx->nproducers, ctx->nconsumers,
           ctx->items_per_prod, ctx->capacity);
    printf("Total items: %d\n", ctx->total_items);
    printf("Total time: %.3f seconds\n", total_time);
    printf("Throughput: %.2f items/sec\n\n", ctx->total_items / total_time);

    printf("Producer times (seconds):\n");
    for (int i = 0; i < ctx->nproducers; ++i)
        printf("  [producer %2d] %.3f\n", i, ctx->prod_times[i]);

    printf("\nConsumer times (seconds):\n");
    for (int i = 0; i < ctx->nconsumers; ++i)
        printf("  [consumer %2d] %.3f\n", i, ctx->cons_times[i]);
    printf("========================================\n");
}

static void *signal_handler(void *arg) {
    signal_ctx *ctx = (signal_ctx *) arg;

    PTHREAD_CHECK(pthread_barrier_wait(&start_barrier), "pthread_barrier_wait");

    sigset_t mask;
    init_signal_mask(&mask);

    struct timespec global_start, global_end;
    clock_gettime(CLOCK_MONOTONIC, &global_start);

    int sig;
    while (running) {
        int s = sigwait(&mask, &sig);
        if (s != 0)
            errExitEN(s, "sigwait");

        switch (sig) {
            case SIGQUIT:
                for (int i = 0; i < ctx->nproducers; ++i)
                    PTHREAD_CHECK(pthread_cancel(ctx->prod_tids[i]), "pthread_cancel");
                for (int i = 0; i < ctx->nconsumers; ++i)
                    PTHREAD_CHECK(pthread_cancel(ctx->cons_tids[i]), "pthread_cancel");
                running = false;
            /* FALLTHROUGH */

            case SIGINT:
                clock_gettime(CLOCK_MONOTONIC, &global_end);
                print_report(ctx, elapsed(&global_start, &global_end));
                break;

            default:
                break;
        }
    }
    return NULL;
}

int main(int argc, char **argv) {
    if (argc != 5) {
        fprintf(stderr, "Usage: %s <producers> <consumers> <items_per_producer> <capacity>\n", argv[0]);
        exit(EXIT_FAILURE);
    }

    int nproducers = atoi(argv[1]);
    int nconsumers = atoi(argv[2]);
    int items_per_prod = atoi(argv[3]);
    int capacity = atoi(argv[4]);

    assert(nproducers > 0 && nconsumers > 0 && items_per_prod > 0 && capacity > 0);

    sigset_t mask;
    init_signal_mask(&mask);
    PTHREAD_CHECK(pthread_sigmask(SIG_BLOCK, &mask, NULL), "pthread_sigmask");

    PTHREAD_CHECK(pthread_key_create(&tsd_key, tsd_destructor), "pthread_key_create");

    int start_barrier_count = nproducers + nconsumers + 1;
    PTHREAD_CHECK(pthread_barrier_init(&start_barrier, NULL, start_barrier_count), "pthread_barrier_init");
    int end_barrier_count = nproducers + nconsumers + 1;
    PTHREAD_CHECK(pthread_barrier_init(&end_barrier, NULL, end_barrier_count), "pthread_barrier_init");

    priority_queue *pq = priority_queue_init(capacity);

    pthread_t prod_tids[nproducers];
    pthread_t cons_tids[nconsumers];
    double prod_times[nproducers];
    double cons_times[nconsumers];

    signal_ctx *sig_ctx = malloc(sizeof(signal_ctx));
    if (NULL == sig_ctx)
        errExitEN(errno, "malloc signal_ctx");

    pthread_t signal_tid;
    PTHREAD_CHECK(pthread_create(&signal_tid, NULL, signal_handler, sig_ctx), "pthread_create");

    for (int i = 0; i < nproducers; ++i) {
        thread_ctx *ctx = malloc(sizeof(thread_ctx));
        if (NULL == ctx)
            errExitEN(errno, "malloc thread_ctx");

        ctx->id = i;
        ctx->items = items_per_prod;
        ctx->pq = pq;
        ctx->elapsed = &prod_times[i];

        PTHREAD_CHECK(pthread_create(&prod_tids[i], NULL, producer, ctx), "pthread_create");
        PTHREAD_CHECK(pthread_detach(prod_tids[i]), "pthread_detach");
    }


    int total_items = items_per_prod * nproducers;
    int base_items = total_items / nconsumers;
    int remainder = total_items % nconsumers;

    for (int i = 0; i < nconsumers; ++i) {
        thread_ctx *ctx = malloc(sizeof(thread_ctx));
        if (NULL == ctx)
            errExitEN(errno, "malloc thread_ctx");

        ctx->id = i;
        ctx->items = base_items + (i < remainder ? 1 : 0);
        ctx->pq = pq;
        ctx->elapsed = &cons_times[i];

        PTHREAD_CHECK(pthread_create(&cons_tids[i], NULL, consumer, ctx), "pthread_create");
        PTHREAD_CHECK(pthread_detach(cons_tids[i]), "pthread_detach");
    }

    sig_ctx->total_items = total_items;
    sig_ctx->items_per_prod = items_per_prod;
    sig_ctx->capacity = capacity;
    sig_ctx->nproducers = nproducers;
    sig_ctx->prod_tids = prod_tids;
    sig_ctx->prod_times = prod_times;
    sig_ctx->nconsumers = nconsumers;
    sig_ctx->cons_tids = cons_tids;
    sig_ctx->cons_times = cons_times;

    PTHREAD_CHECK(pthread_barrier_wait(&end_barrier), "pthread_barrier_wait");

    running = false;
    PTHREAD_CHECK(pthread_kill(signal_tid, SIGINT), "pthread_kill");
    PTHREAD_CHECK(pthread_join(signal_tid, NULL), "pthread_join");

    free(sig_ctx);
    priority_queue_destroy(pq);
    PTHREAD_CHECK(pthread_barrier_destroy(&end_barrier), "pthread_barrier_destroy");
    PTHREAD_CHECK(pthread_barrier_destroy(&start_barrier), "pthread_barrier_destroy");
    PTHREAD_CHECK(pthread_key_delete(tsd_key), "pthread_key_delete");

    return 0;
}
