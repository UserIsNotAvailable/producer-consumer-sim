#pragma once

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define errExitEN(errnum, msg) do { \
    errno = (errnum); \
    fprintf(stderr, "[%s:%d] ", __FILE__, __LINE__); \
    perror(msg); \
    exit(EXIT_FAILURE); \
} while (0)

#define PTHREAD_CHECK(call, msg) do { \
    int s = (call); \
    if (s != 0 && s != PTHREAD_BARRIER_SERIAL_THREAD) { \
        fprintf(stderr, "[%s:%d] ", __FILE__, __LINE__); \
        errno = s; \
        perror(msg); \
        exit(EXIT_FAILURE); \
    } \
} while (0)
