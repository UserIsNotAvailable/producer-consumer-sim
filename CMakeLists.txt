cmake_minimum_required(VERSION 3.28)
project(producer-consumer-sim C)
set(CMAKE_C_STANDARD 23)
add_executable(
        ring_buffer
        main.c
        ring_buffer.c
)
add_executable(
        priority_queue
        main_priority.c
        priority_queue.c
)
