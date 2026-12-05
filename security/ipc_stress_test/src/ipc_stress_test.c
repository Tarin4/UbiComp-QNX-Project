
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>

#include "../../../common/irrigation_ipc.h"

#define CLIENT_COUNT 4
#define REQUEST_COUNT 1000
#define TIMEOUT_NS UINT64_C(3000000000)

typedef struct {
    int id;
    int successful;
    int failed;
    int timeouts;
    double minimum;
    double maximum;
    double total;
} worker_stats_t;

static const char *analytics_token;

static double elapsed_us(
    const struct timespec *start,
    const struct timespec *end)
{
    return (end->tv_sec - start->tv_sec) * 1000000.0
         + (end->tv_nsec - start->tv_nsec) / 1000.0;
}

static void *stress_worker(void *arg)
{
    worker_stats_t *stats = arg;

    int coid = name_open(BROKER_ATTACH_NAME, 0);

    if (coid == -1) {
        perror("name_open");
        stats->failed = REQUEST_COUNT;
        return NULL;
    }

    for (int i = 0; i < REQUEST_COUNT; i++) {
        ipc_request_t request = {0};
        ipc_reply_t reply = {0};

        request.type = MSG_HEARTBEAT;
        request.version = IPC_PROTOCOL_VERSION;
        request.sender_role = ROLE_ANALYTICS;
        request.sequence =
            stats->id * REQUEST_COUNT + i + 1;

        snprintf(request.auth_token,
                 sizeof(request.auth_token),
                 "%s", analytics_token);

        request.checksum =
            IPC_CHECKSUM(request, ipc_request_t);

        struct timespec start, end;
        uint64_t timeout = TIMEOUT_NS;

        clock_gettime(CLOCK_MONOTONIC, &start);

        if (TimerTimeout(
                CLOCK_MONOTONIC,
                _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                NULL, &timeout, NULL) == -1) {
            stats->failed++;
            continue;
        }

        int rc = MsgSend(
            coid,
            &request, sizeof(request),
            &reply, sizeof(reply));

        int send_error = errno;

        clock_gettime(CLOCK_MONOTONIC, &end);

        double latency = elapsed_us(&start, &end);

        if (rc == -1) {
            if (send_error == ETIMEDOUT)
                stats->timeouts++;

            stats->failed++;
            continue;
        }

        if (reply.status != IPC_SUCCESS ||
            reply.sequence != request.sequence) {
            stats->failed++;
            continue;
        }

        if (stats->successful == 0 ||
            latency < stats->minimum)
            stats->minimum = latency;

        if (latency > stats->maximum)
            stats->maximum = latency;

        stats->total += latency;
        stats->successful++;
    }

    name_close(coid);

    return NULL;
}

int main(void)
{
    pthread_t threads[CLIENT_COUNT];
    worker_stats_t stats[CLIENT_COUNT] = {0};
    int created[CLIENT_COUNT] = {0};

    analytics_token = getenv("IRRIGATION_ANALYTICS_TOKEN");

    if (!analytics_token || !analytics_token[0] ||
        strlen(analytics_token) >= AUTH_TOKEN_SIZE) {
        fprintf(stderr, "[ERROR] Missing or invalid analytics token\n");
        return EXIT_FAILURE;
    }

    printf("=== CONCURRENT IPC STRESS TEST ===\n");
    printf("Client threads: %d\n", CLIENT_COUNT);
    printf("Requests per thread: %d\n", REQUEST_COUNT);
    printf("Total planned requests: %d\n\n",
           CLIENT_COUNT * REQUEST_COUNT);

    struct timespec start, end;
    clock_gettime(CLOCK_MONOTONIC, &start);

    for (int i = 0; i < CLIENT_COUNT; i++) {
        stats[i].id = i;

        if (pthread_create(&threads[i], NULL,
                           stress_worker, &stats[i]) == 0) {
            created[i] = 1;
        } else {
            stats[i].failed = REQUEST_COUNT;
            printf("[ERROR] Thread %d creation failed\n", i + 1);
        }
    }

    for (int i = 0; i < CLIENT_COUNT; i++) {
        if (created[i])
            pthread_join(threads[i], NULL);
    }

    clock_gettime(CLOCK_MONOTONIC, &end);

    int successful = 0;
    int failed = 0;
    int timeouts = 0;

    double minimum = 0;
    double maximum = 0;
    double total = 0;

    for (int i = 0; i < CLIENT_COUNT; i++) {
        printf("[CLIENT %d] Success=%d Failed=%d Timeouts=%d\n",
               i + 1,
               stats[i].successful,
               stats[i].failed,
               stats[i].timeouts);

        if (stats[i].successful > 0) {
            if (successful == 0 ||
                stats[i].minimum < minimum)
                minimum = stats[i].minimum;

            if (stats[i].maximum > maximum)
                maximum = stats[i].maximum;
        }

        successful += stats[i].successful;
        failed += stats[i].failed;
        timeouts += stats[i].timeouts;
        total += stats[i].total;
    }

    double seconds = elapsed_us(&start, &end) / 1000000.0;

    printf("\n=== STRESS TEST SUMMARY ===\n");
    printf("Successful requests: %d\n", successful);
    printf("Failed requests: %d\n", failed);
    printf("Timeouts: %d\n", timeouts);

    if (successful > 0) {
        printf("Minimum latency: %.3f us\n", minimum);
        printf("Average latency: %.3f us\n", total / successful);
        printf("Maximum observed latency: %.3f us\n", maximum);
    }

    printf("Total execution time: %.3f seconds\n", seconds);

    if (seconds > 0)
        printf("Throughput: %.2f successful requests/sec\n",
               successful / seconds);

    printf("Result: %s\n",
           failed == 0 ? "PASS" : "FAIL");

    return failed == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}
