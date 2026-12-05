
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
#define FAULT_INTERVAL 10
#define TIMEOUT_NS UINT64_C(3000000000)

typedef struct {
    int id;
    int successful;
    int failed;
    int timeouts;
    int injected;
    int rejected;
    int unexpected_acceptance;
    int token_rejected;
    int checksum_rejected;
    double minimum;
    double maximum;
    double total;
} worker_stats_t;

static const char *analytics_token;
static int fault_mode = 0;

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

        int expected_status = IPC_SUCCESS;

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

        if (fault_mode &&
            (i + 1) % FAULT_INTERVAL == 0) {

            stats->injected++;

            if (((i + 1) / FAULT_INTERVAL) % 2 == 0) {

                snprintf(request.auth_token,
                         sizeof(request.auth_token),
                         "%s",
                         "deliberately_invalid_token");

                if (strcmp(request.auth_token,
                           analytics_token) == 0) {
                    request.auth_token[0] = '\0';
                }

                request.checksum =
                    IPC_CHECKSUM(request, ipc_request_t);

                expected_status = IPC_INVALID_TOKEN;

            } else {

                request.checksum ^= UINT32_C(1);

                expected_status = IPC_INVALID_CHECKSUM;
            }
        }

        struct timespec start, end;
        uint64_t timeout = TIMEOUT_NS;

        if (clock_gettime(CLOCK_MONOTONIC, &start) == -1) {
            stats->failed++;
            continue;
        }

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

        if (clock_gettime(CLOCK_MONOTONIC, &end) == -1) {
            stats->failed++;
            continue;
        }

        double latency = elapsed_us(&start, &end);

        if (rc == -1) {
            if (send_error == ETIMEDOUT)
                stats->timeouts++;

            stats->failed++;
            continue;
        }

        if (expected_status != IPC_SUCCESS &&
            reply.status == IPC_SUCCESS) {

            stats->unexpected_acceptance++;
            stats->failed++;
            continue;
        }

        if (reply.status != expected_status ||
            reply.sequence != request.sequence) {

            stats->failed++;
            continue;
        }

        if (expected_status != IPC_SUCCESS) {

            stats->rejected++;

            if (expected_status == IPC_INVALID_TOKEN)
                stats->token_rejected++;

            if (expected_status == IPC_INVALID_CHECKSUM)
                stats->checksum_rejected++;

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

        fprintf(stderr,
                "[ERROR] Missing or invalid analytics token\n");

        return EXIT_FAILURE;
    }

    const char *mode = getenv("IPC_FAULT_MODE");

    if (mode && strcmp(mode, "1") == 0)
        fault_mode = 1;

    printf("=== CONCURRENT IPC STRESS TEST ===\n");

    printf("Mode: %s\n",
           fault_mode ? "FAULT INJECTION" : "NORMAL");

    printf("Client threads: %d\n", CLIENT_COUNT);

    printf("Requests per thread: %d\n", REQUEST_COUNT);

    printf("Total planned requests: %d\n\n",
           CLIENT_COUNT * REQUEST_COUNT);

    struct timespec start, end;

    if (clock_gettime(CLOCK_MONOTONIC, &start) == -1) {
        perror("clock_gettime");
        return EXIT_FAILURE;
    }

    for (int i = 0; i < CLIENT_COUNT; i++) {

        stats[i].id = i;

        if (pthread_create(&threads[i], NULL,
                           stress_worker, &stats[i]) == 0) {

            created[i] = 1;

        } else {

            stats[i].failed = REQUEST_COUNT;

            printf("[ERROR] Thread %d creation failed\n",
                   i + 1);
        }
    }

    for (int i = 0; i < CLIENT_COUNT; i++) {

        if (created[i])
            pthread_join(threads[i], NULL);
    }

    if (clock_gettime(CLOCK_MONOTONIC, &end) == -1) {
        perror("clock_gettime");
        return EXIT_FAILURE;
    }

    int successful = 0;
    int failed = 0;
    int timeouts = 0;
    int injected = 0;
    int rejected = 0;
    int unexpected_acceptance = 0;
    int token_rejected = 0;
    int checksum_rejected = 0;

    double minimum = 0;
    double maximum = 0;
    double total = 0;

    for (int i = 0; i < CLIENT_COUNT; i++) {

        printf("[CLIENT %d] "
               "Success=%d Rejected=%d "
               "Failed=%d Timeouts=%d\n",
               i + 1,
               stats[i].successful,
               stats[i].rejected,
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
        injected += stats[i].injected;
        rejected += stats[i].rejected;

        unexpected_acceptance +=
            stats[i].unexpected_acceptance;

        token_rejected += stats[i].token_rejected;
        checksum_rejected += stats[i].checksum_rejected;

        total += stats[i].total;
    }

    double seconds =
        elapsed_us(&start, &end) / 1000000.0;

    int planned = CLIENT_COUNT * REQUEST_COUNT;

    int expected_faults = fault_mode ?
        CLIENT_COUNT * (REQUEST_COUNT / FAULT_INTERVAL) : 0;

    int expected_valid = planned - expected_faults;

    printf("\n=== STRESS TEST SUMMARY ===\n");

    printf("Mode: %s\n",
           fault_mode ? "FAULT INJECTION" : "NORMAL");

    printf("Successful valid requests: %d\n", successful);

    printf("Failed requests: %d\n", failed);

    printf("Timeouts: %d\n", timeouts);

    if (fault_mode) {

        printf("\n=== FAULT INJECTION RESULTS ===\n");

        printf("Injected faults: %d\n", injected);

        printf("Correctly rejected faults: %d\n", rejected);

        printf("Invalid tokens rejected: %d\n",
               token_rejected);

        printf("Corrupted checksums rejected: %d\n",
               checksum_rejected);

        printf("Unexpectedly accepted faults: %d\n",
               unexpected_acceptance);
    }

    if (successful > 0) {

        printf("\n=== TIMING RESULTS ===\n");

        printf("Minimum valid-request latency: %.3f us\n",
               minimum);

        printf("Average valid-request latency: %.3f us\n",
               total / successful);

        printf("Maximum observed latency: %.3f us\n",
               maximum);
    }

    printf("Total execution time: %.3f seconds\n",
           seconds);

    if (seconds > 0) {

        printf("Valid-request throughput: "
               "%.2f requests/sec\n",
               successful / seconds);

        printf("Total correctly handled throughput: "
               "%.2f requests/sec\n",
               (successful + rejected) / seconds);
    }

    int pass =
        failed == 0 &&
        timeouts == 0 &&
        unexpected_acceptance == 0 &&
        successful == expected_valid &&
        injected == expected_faults &&
        rejected == expected_faults &&
        successful + rejected == planned;

    printf("\nResult: %s\n", pass ? "PASS" : "FAIL");

    return pass ? EXIT_SUCCESS : EXIT_FAILURE;
}

