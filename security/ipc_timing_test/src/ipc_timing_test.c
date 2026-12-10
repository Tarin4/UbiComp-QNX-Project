
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>
#include <unistd.h>
#include <sys/neutrino.h>

#define TRIALS 10
#define SERVER_DELAY_MS 200
#define DEADLINE_MS 50
#define TIMEOUT_MS 30

typedef struct {
    int chid;
} server_config_t;

typedef struct {
    int completed;
    int replies;
    int timeouts;
    int errors;
    int deadline_misses;
    int service_misses;
    int safe_fallbacks;
    double minimum;
    double maximum;
    double total;
} timing_stats_t;

static double elapsed_ms(
    const struct timespec *start,
    const struct timespec *end)
{
    return (end->tv_sec - start->tv_sec) * 1000.0
         + (end->tv_nsec - start->tv_nsec) / 1000000.0;
}

static void *delayed_server(void *arg)
{
    server_config_t *config = arg;

    int request = 0;
    int reply = 1;

    int rcvid = MsgReceive(
        config->chid,
        &request,
        sizeof(request),
        NULL);

    if (rcvid <= 0)
        return NULL;

    struct timespec delay = {
        SERVER_DELAY_MS / 1000,
        (SERVER_DELAY_MS % 1000) * 1000000L
    };

    while (nanosleep(&delay, &delay) == -1) {
        if (errno != EINTR) {
            MsgError(rcvid, EIO);
            return NULL;
        }
    }

    MsgReply(rcvid, EOK, &reply, sizeof(reply));

    return NULL;
}

static int run_trial(
    int resolution,
    int trial,
    timing_stats_t *stats)
{
    pthread_t server_thread;
    server_config_t config;

    int chid = ChannelCreate(0);

    if (chid == -1) {
        perror("ChannelCreate");
        return -1;
    }

    int coid = ConnectAttach(
        0, getpid(), chid,
        _NTO_SIDE_CHANNEL, 0);

    if (coid == -1) {
        perror("ConnectAttach");
        ChannelDestroy(chid);
        return -1;
    }

    config.chid = chid;

    if (pthread_create(
            &server_thread,
            NULL,
            delayed_server,
            &config) != 0) {

        fprintf(stderr,
                "Server thread creation failed\n");

        ConnectDetach(coid);
        ChannelDestroy(chid);
        return -1;
    }

    int request = trial;
    int reply = 0;
    int simulated_pump_state = 1;

    struct timespec start, end;

    if (clock_gettime(CLOCK_MONOTONIC, &start) == -1)
        goto cleanup_error;

    if (resolution) {

        uint64_t timeout =
            (uint64_t)TIMEOUT_MS * UINT64_C(1000000);

        if (TimerTimeout(
                CLOCK_MONOTONIC,
                _NTO_TIMEOUT_SEND |
                _NTO_TIMEOUT_REPLY,
                NULL,
                &timeout,
                NULL) == -1) {

            perror("TimerTimeout");
            goto cleanup_error;
        }
    }

    int rc = MsgSend(
        coid,
        &request,
        sizeof(request),
        &reply,
        sizeof(reply));

    int send_error = errno;

    int fallback = 0;

    if (rc == -1 && send_error == ETIMEDOUT) {

        simulated_pump_state = 0;
        fallback = 1;
    }

    if (clock_gettime(CLOCK_MONOTONIC, &end) == -1)
        goto cleanup_error;

    double latency = elapsed_ms(&start, &end);

    if (stats->completed == 0 ||
        latency < stats->minimum)
        stats->minimum = latency;

    if (latency > stats->maximum)
        stats->maximum = latency;

    stats->total += latency;
    stats->completed++;

    int valid_reply = rc == 0 && reply == 1;

    if (valid_reply) {
        stats->replies++;
    } else if (fallback) {
        stats->timeouts++;
        stats->safe_fallbacks++;
    } else {
        stats->errors++;
    }

    if (latency > DEADLINE_MS ||
        (!valid_reply && !fallback))
        stats->deadline_misses++;

    if (!valid_reply || latency > DEADLINE_MS)
        stats->service_misses++;

    printf(
        "[Trial %02d] Time=%.3f ms | %s | "
        "Client deadline=%s\n",
        trial,
        latency,
        valid_reply ? "REPLIED" :
        fallback ? "TIMEOUT - SAFE FALLBACK" :
        "ERROR",
        latency <= DEADLINE_MS &&
        (valid_reply || fallback) ?
        "MET" : "MISSED");

    if (fallback) {

        printf(
            "           Simulated pump: %s\n",
            simulated_pump_state == 0 ?
            "OFF" : "ON");
    }

    ConnectDetach(coid);
    ChannelDestroy(chid);
    pthread_join(server_thread, NULL);

    return 0;

cleanup_error:

    ConnectDetach(coid);
    ChannelDestroy(chid);
    pthread_join(server_thread, NULL);

    return -1;
}

static int run_experiment(
    int resolution,
    timing_stats_t *stats)
{
    printf("\n=== %s RUN ===\n",
           resolution ?
           "QNX RESOLUTION" : "BASELINE");

    printf("Server delay: %d ms\n",
           SERVER_DELAY_MS);

    printf("Client deadline: %d ms\n",
           DEADLINE_MS);

    if (resolution)
        printf("IPC timeout: %d ms\n", TIMEOUT_MS);
    else
        printf("IPC timeout: DISABLED\n");

    printf("\n");

    for (int i = 1; i <= TRIALS; i++) {

        if (run_trial(resolution, i, stats) == -1)
            return -1;
    }

    return 0;
}

static double average(const timing_stats_t *stats)
{
    return stats->completed > 0 ?
        stats->total / stats->completed : 0.0;
}

int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    timing_stats_t baseline = {0};
    timing_stats_t resolution = {0};

    printf("========================================\n");
    printf(" SMART IRRIGATION IPC TIMING EXPERIMENT\n");
    printf("========================================\n");

    printf("Trials per mode: %d\n", TRIALS);

    if (run_experiment(0, &baseline) == -1)
        return EXIT_FAILURE;

    if (run_experiment(1, &resolution) == -1)
        return EXIT_FAILURE;

    printf("\n=== COMPARATIVE TIMING RESULTS ===\n\n");

    printf("%-27s %12s %12s\n",
           "Metric", "Baseline", "Resolution");

    printf("--------------------------------"
           "----------------------\n");

    printf("%-27s %12d %12d\n",
           "Completed trials",
           baseline.completed,
           resolution.completed);

    printf("%-27s %12.3f %12.3f\n",
           "Minimum latency (ms)",
           baseline.minimum,
           resolution.minimum);

    printf("%-27s %12.3f %12.3f\n",
           "Average latency (ms)",
           average(&baseline),
           average(&resolution));

    printf("%-27s %12.3f %12.3f\n",
           "Maximum observed (ms)",
           baseline.maximum,
           resolution.maximum);

    printf("%-27s %12d %12d\n",
           "Successful IPC replies",
           baseline.replies,
           resolution.replies);

    printf("%-27s %12d %12d\n",
           "Timeouts",
           baseline.timeouts,
           resolution.timeouts);

    printf("%-27s %12d %12d\n",
           "Client deadline misses",
           baseline.deadline_misses,
           resolution.deadline_misses);

    printf("%-27s %12d %12d\n",
           "Service deadline misses",
           baseline.service_misses,
           resolution.service_misses);

    printf("%-27s %12d %12d\n",
           "Safe fallback actions",
           baseline.safe_fallbacks,
           resolution.safe_fallbacks);

    printf("%-27s %12d %12d\n",
           "Unexpected errors",
           baseline.errors,
           resolution.errors);

    if (average(&baseline) > 0) {

        double improvement =
            (average(&baseline) -
             average(&resolution)) /
            average(&baseline) * 100.0;

        printf("\nClient waiting reduction: %.2f%%\n",
               improvement);
    }

    int pass =
        baseline.completed == TRIALS &&
        resolution.completed == TRIALS &&
        baseline.errors == 0 &&
        resolution.errors == 0 &&
        baseline.replies == TRIALS &&
        baseline.deadline_misses == TRIALS &&
        resolution.timeouts == TRIALS &&
        resolution.safe_fallbacks == TRIALS &&
        resolution.deadline_misses == 0;

    printf("\nExperiment result: %s\n",
           pass ? "PASS" : "FAIL");

    return pass ? EXIT_SUCCESS : EXIT_FAILURE;
}

