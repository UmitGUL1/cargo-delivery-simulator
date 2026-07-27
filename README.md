# Cargo Delivery Simulator

A multithreaded cargo delivery simulator written in C using POSIX threads. The project simulates a delivery company where customer orders are scheduled through a priority queue and processed concurrently by courier threads.

## Features

- Multi-threaded architecture using POSIX Threads
- Priority-based order scheduling
- Producer–Consumer workflow
- Thread-safe priority queue
- Mutex and condition variable synchronization
- Atomic counters for statistics
- Graceful shutdown with `SIGINT`
- Thread-safe logging
- Performance statistics

## Architecture

```text
Orders File
     |
     v
+-------------+
|  Producer   |
+------+------+ 
       |
       v
+------------------+
|  Priority Queue  |
+--------+---------+
         |
   +-----+-----+-----+
   |           |     |
   v           v     v
Courier 1  Courier 2 ... Courier N
         |
         v
 Delivery Statistics
```

## Technologies

- C11
- POSIX Threads (`pthread`)
- Mutexes
- Condition Variables
- Atomic Operations
- Priority Queue

## Project Structure

```text
.
├── main.c
├── Makefile
├── README.md
├── LICENSE
├── .gitignore
├── tests/
└── docs/
```

## Build

```bash
make
```

or

```bash
gcc -std=c11 -Wall -Wextra -Wpedantic main.c -o cargo_simulator -pthread
```

## Usage

```bash
./cargo_simulator <orders_file>
```

## Learning Objectives

- Concurrent Programming
- Producer–Consumer Pattern
- Thread Synchronization
- Priority Scheduling
- Atomic Operations
- Resource Management

## Author

**Ümit Gül**  
Computer Engineering Student  
Gebze Technical University
