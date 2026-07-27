#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define MAX_NAME_LEN 32
#define DELIVERY_UNIT_MS 500L

typedef enum {
    PRIORITY_EXPRESS = 1,
    PRIORITY_STANDARD = 2,
    PRIORITY_ECONOMY = 3
} Priority;

typedef struct Order {
    int id;
    char recipient[MAX_NAME_LEN + 1];
    Priority priority;
    int duration_units;
    struct Order *next;
} Order;

typedef struct {
    int completed;
    long total_time_ms;
} CourierStats;

static Order *queue_head = NULL;
static int pending_orders = 0;
static int active_deliveries = 0;
static bool accepting_orders = true;
static bool shutdown_mode = false;
static bool shift_done = false;

static pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t queue_cond = PTHREAD_COND_INITIALIZER;
static pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;

static _Atomic int completed_orders = 0;
static _Atomic int cancelled_orders = 0;
static _Atomic long total_delivery_time = 0;

static volatile sig_atomic_t sigint_seen = 0;

static CourierStats *courier_stats = NULL;
static int courier_count = 0;
static int total_orders = 0;

static void handle_sigint(int signo)
{
    (void)signo;
    sigint_seen = 1;
}

static const char *priority_to_string(Priority priority)
{
    switch (priority) {
    case PRIORITY_EXPRESS:
        return "EXPRESS";
    case PRIORITY_STANDARD:
        return "STANDARD";
    case PRIORITY_ECONOMY:
        return "ECONOMY";
    default:
        return "UNKNOWN";
    }
}

static bool parse_priority(const char *text, Priority *priority)
{
    if (strcmp(text, "EXPRESS") == 0) {
        *priority = PRIORITY_EXPRESS;
        return true;
    }
    if (strcmp(text, "STANDARD") == 0) {
        *priority = PRIORITY_STANDARD;
        return true;
    }
    if (strcmp(text, "ECONOMY") == 0) {
        *priority = PRIORITY_ECONOMY;
        return true;
    }
    return false;
}

static void log_line(const char *format, ...)
{
    va_list args;

    pthread_mutex_lock(&log_mutex);
    va_start(args, format);
    vprintf(format, args);
    va_end(args);
    fflush(stdout);
    pthread_mutex_unlock(&log_mutex);
}

static bool order_precedes(const Order *left, const Order *right)
{
    if (left->priority != right->priority) {
        return left->priority < right->priority;
    }
    return left->id < right->id;
}

static void insert_order(Order *order)
{
    Order **current = &queue_head;

    while (*current != NULL && !order_precedes(order, *current)) {
        current = &(*current)->next;
    }

    order->next = *current;
    *current = order;
    pending_orders++;
    total_orders++;
}

static Order *pop_order(void)
{
    Order *order = queue_head;

    if (order != NULL) {
        queue_head = order->next;
        order->next = NULL;
        pending_orders--;
    }

    return order;
}

static void sleep_ms(long milliseconds)
{
    struct timespec request;
    struct timespec remaining;

    request.tv_sec = milliseconds / 1000L;
    request.tv_nsec = (milliseconds % 1000L) * 1000000L;

    while (nanosleep(&request, &remaining) == -1 && errno == EINTR) {
        request = remaining;
    }
}

static void free_order(Order *order)
{
    free(order);
}

static void *courier_main(void *arg)
{
    int courier_id = *(int *)arg;

    for (;;) {
        pthread_mutex_lock(&queue_mutex);

        while (queue_head == NULL && !shift_done && !shutdown_mode) {
            log_line("[COURIER-%d] WAITING\n", courier_id);
            pthread_cond_wait(&queue_cond, &queue_mutex);
        }

        if (shift_done || shutdown_mode || !accepting_orders) {
            pthread_mutex_unlock(&queue_mutex);
            log_line("[COURIER-%d] SHIFT_OVER\n", courier_id);
            return NULL;
        }

        Order *order = pop_order();
        active_deliveries++;
        log_line("[COURIER-%d] DELIVERY_START id=%d recipient=%s priority=%s\n",
                 courier_id, order->id, order->recipient,
                 priority_to_string(order->priority));
        pthread_mutex_unlock(&queue_mutex);

        long duration_ms = (long)order->duration_units * DELIVERY_UNIT_MS;
        sleep_ms(duration_ms);

        atomic_fetch_add(&completed_orders, 1);
        atomic_fetch_add(&total_delivery_time, duration_ms);
        courier_stats[courier_id - 1].completed++;
        courier_stats[courier_id - 1].total_time_ms += duration_ms;

        log_line("[COURIER-%d] DELIVERY_COMPLETE id=%d recipient=%s duration=%ldms\n",
                 courier_id, order->id, order->recipient, duration_ms);

        free_order(order);

        pthread_mutex_lock(&queue_mutex);
        active_deliveries--;
        if (queue_head == NULL && active_deliveries == 0) {
            shift_done = true;
            pthread_cond_broadcast(&queue_cond);
        }
        pthread_mutex_unlock(&queue_mutex);
    }
}

static void cancel_pending_orders_locked(void)
{
    int cancelled_now = pending_orders;
    Order *current = queue_head;

    shutdown_mode = true;
    accepting_orders = false;
    queue_head = NULL;
    pending_orders = 0;

    log_line("[CARGOGTU] SIGINT_RECEIVED pending_orders=%d\n", cancelled_now);

    while (current != NULL) {
        Order *next = current->next;
        atomic_fetch_add(&cancelled_orders, 1);
        log_line("[CARGOGTU] ORDER_CANCELLED id=%d recipient=%s priority=%s\n",
                 current->id, current->recipient,
                 priority_to_string(current->priority));
        free_order(current);
        current = next;
    }

    if (active_deliveries == 0) {
        shift_done = true;
    }
    pthread_cond_broadcast(&queue_cond);
}

static bool is_alnum_or_underscore_string(const char *text)
{
    size_t i;

    for (i = 0; text[i] != '\0'; i++) {
        char c = text[i];
        if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
              (c >= '0' && c <= '9') || c == '_')) {
            return false;
        }
    }

    return i > 0 && i <= MAX_NAME_LEN;
}

static bool parse_line(const char *line, Order *order)
{
    char name[MAX_NAME_LEN + 2];
    char priority_text[16];
    char extra[2];
    int duration;
    int id;
    Priority priority;
    int matched = sscanf(line, " %d %33s %15s %d %1s",
                         &id, name, priority_text, &duration, extra);

    if (matched != 4 || id < 0 || duration <= 0) {
        return false;
    }
    if (!is_alnum_or_underscore_string(name)) {
        return false;
    }
    if (!parse_priority(priority_text, &priority)) {
        return false;
    }

    order->id = id;
    strncpy(order->recipient, name, MAX_NAME_LEN);
    order->recipient[MAX_NAME_LEN] = '\0';
    order->priority = priority;
    order->duration_units = duration;
    order->next = NULL;
    return true;
}

static bool load_orders(const char *input_path)
{
    FILE *file = fopen(input_path, "r");
    char line[256];

    if (file == NULL) {
        return false;
    }

    while (fgets(line, sizeof(line), file) != NULL) {
        Order parsed;
        Order *order;

        if (!parse_line(line, &parsed)) {
            continue;
        }

        order = malloc(sizeof(*order));
        if (order == NULL) {
            fclose(file);
            return false;
        }

        *order = parsed;
        insert_order(order);
    }

    fclose(file);
    return true;
}

static void free_queue(void)
{
    Order *current = queue_head;

    while (current != NULL) {
        Order *next = current->next;
        free_order(current);
        current = next;
    }
    queue_head = NULL;
    pending_orders = 0;
}

static bool write_stats(const char *stats_path)
{
    FILE *file = fopen(stats_path, "w");
    int completed = atomic_load(&completed_orders);
    int cancelled = atomic_load(&cancelled_orders);
    long total_time = atomic_load(&total_delivery_time);
    long average = completed == 0 ? 0 : total_time / completed;
    int i;

    if (file == NULL) {
        return false;
    }

    fprintf(file, "SHIFT_SUMMARY\n");
    fprintf(file, "Total orders    : %d\n", total_orders);
    fprintf(file, "Completed       : %d\n", completed);
    fprintf(file, "Cancelled       : %d\n", cancelled);
    fprintf(file, "Total time      : %ldms\n", total_time);
    fprintf(file, "Avg per order   : %ldms\n\n", average);
    fprintf(file, "COURIER_STATS\n");

    for (i = 0; i < courier_count; i++) {
        fprintf(file, "Courier-%d  completed=%d  total_time=%ldms\n",
                i + 1, courier_stats[i].completed,
                courier_stats[i].total_time_ms);
    }

    fclose(file);
    return true;
}

static void usage(const char *program_name)
{
    fprintf(stderr, "Usage: %s -n <num_couriers> -i <orders.txt> -s <stats.txt>\n",
            program_name);
}

static bool parse_args(int argc, char **argv, int *num_couriers,
                       char **input_path, char **stats_path)
{
    int option;
    char *endptr;
    long parsed_couriers;

    opterr = 0;
    while ((option = getopt(argc, argv, "n:i:s:")) != -1) {
        switch (option) {
        case 'n':
            errno = 0;
            parsed_couriers = strtol(optarg, &endptr, 10);
            if (errno != 0 || *endptr != '\0' || parsed_couriers < 1 ||
                parsed_couriers > 100000) {
                return false;
            }
            *num_couriers = (int)parsed_couriers;
            break;
        case 'i':
            *input_path = optarg;
            break;
        case 's':
            *stats_path = optarg;
            break;
        default:
            return false;
        }
    }

    return *num_couriers >= 1 && *input_path != NULL &&
           *stats_path != NULL && optind == argc;
}

int main(int argc, char **argv)
{
    int num_couriers = 0;
    char *input_path = NULL;
    char *stats_path = NULL;
    pthread_t *threads = NULL;
    int *thread_ids = NULL;
    struct sigaction action;
    int i;
    bool ok = true;

    if (!parse_args(argc, argv, &num_couriers, &input_path, &stats_path)) {
        usage(argv[0]);
        return EXIT_FAILURE;
    }

    memset(&action, 0, sizeof(action));
    action.sa_handler = handle_sigint;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGINT, &action, NULL) == -1) {
        perror("sigaction");
        return EXIT_FAILURE;
    }

    if (!load_orders(input_path)) {
        fprintf(stderr, "Failed to read input file: %s\n", input_path);
        free_queue();
        return EXIT_FAILURE;
    }

    courier_count = num_couriers;
    courier_stats = calloc((size_t)courier_count, sizeof(*courier_stats));
    threads = calloc((size_t)courier_count, sizeof(*threads));
    thread_ids = calloc((size_t)courier_count, sizeof(*thread_ids));
    if (courier_stats == NULL || threads == NULL || thread_ids == NULL) {
        fprintf(stderr, "Memory allocation failed\n");
        free(courier_stats);
        free(threads);
        free(thread_ids);
        free_queue();
        return EXIT_FAILURE;
    }

    log_line("[CARGOGTU] SHIFT_START couriers=%d orders=%d\n",
             courier_count, total_orders);
    for (Order *current = queue_head; current != NULL; current = current->next) {
        log_line("[CARGOGTU] ORDER_QUEUED id=%d recipient=%s priority=%s duration=%d\n",
                 current->id, current->recipient,
                 priority_to_string(current->priority),
                 current->duration_units);
    }

    if (total_orders == 0) {
        shift_done = true;
    }

    for (i = 0; i < courier_count; i++) {
        thread_ids[i] = i + 1;
        if (pthread_create(&threads[i], NULL, courier_main,
                           &thread_ids[i]) != 0) {
            fprintf(stderr, "Failed to create courier thread %d\n", i + 1);
            ok = false;
            pthread_mutex_lock(&queue_mutex);
            shutdown_mode = true;
            shift_done = true;
            pthread_cond_broadcast(&queue_cond);
            pthread_mutex_unlock(&queue_mutex);
            courier_count = i;
            break;
        }
    }

    while (ok) {
        struct timespec deadline;

        pthread_mutex_lock(&queue_mutex);
        if (sigint_seen && !shutdown_mode) {
            cancel_pending_orders_locked();
        }
        if (shift_done) {
            pthread_mutex_unlock(&queue_mutex);
            break;
        }

        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_nsec += 100000000L;
        if (deadline.tv_nsec >= 1000000000L) {
            deadline.tv_sec++;
            deadline.tv_nsec -= 1000000000L;
        }
        pthread_cond_timedwait(&queue_cond, &queue_mutex, &deadline);
        pthread_mutex_unlock(&queue_mutex);
    }

    for (i = 0; i < courier_count; i++) {
        pthread_join(threads[i], NULL);
    }

    log_line("[CARGOGTU] SHIFT_END completed=%d cancelled=%d total_time=%ldms\n",
             atomic_load(&completed_orders),
             atomic_load(&cancelled_orders),
             atomic_load(&total_delivery_time));

    if (!write_stats(stats_path)) {
        fprintf(stderr, "Failed to write stats file: %s\n", stats_path);
        ok = false;
    }

    log_line("[CARGOGTU] SHUTDOWN_COMPLETE\n");

    free_queue();
    free(courier_stats);
    free(threads);
    free(thread_ids);

    return ok ? EXIT_SUCCESS : EXIT_FAILURE;
}
