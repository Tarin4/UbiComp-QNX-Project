
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>

static pthread_mutex_t telemetry_mutex =
    PTHREAD_MUTEX_INITIALIZER;

static pthread_mutex_t security_mutex =
    PTHREAD_MUTEX_INITIALIZER;

static pthread_barrier_t barrier;

static int prevent_mode = 0;

static double elapsed_ms(struct timespec start,
                         struct timespec end)
{
    return (end.tv_sec - start.tv_sec) * 1000.0 +
           (end.tv_nsec - start.tv_nsec) / 1000000.0;
}

static void *worker(void *arg)
{
    int id = *(int *)arg;

    const char *name = id == 1 ?
        "TELEMETRY" : "SECURITY";

    pthread_mutex_t *first;
    pthread_mutex_t *second;

    const char *first_name;
    const char *second_name;

    struct timespec start, end, timeout;

    if (prevent_mode || id == 1) {
        first = &telemetry_mutex;
        second = &security_mutex;
        first_name = "Telemetry mutex";
        second_name = "Security mutex";
    } else {
        first = &security_mutex;
        second = &telemetry_mutex;
        first_name = "Security mutex";
        second_name = "Telemetry mutex";
    }

    clock_gettime(CLOCK_MONOTONIC, &start);

    pthread_mutex_lock(first);

    printf("[%s] Acquired %s\n",
           name, first_name);

    if (!prevent_mode) {
        pthread_barrier_wait(&barrier);
    }

    printf("[%s] Waiting for %s\n",
           name, second_name);

    clock_gettime(CLOCK_REALTIME, &timeout);
    timeout.tv_sec += 2;

    int result = pthread_mutex_timedlock(
        second, &timeout);

    if (result == ETIMEDOUT) {

        printf("[%s] DEADLOCK TIMEOUT DETECTED\n",
               name);

        pthread_mutex_unlock(first);

        printf("[%s] Recovery: released %s\n",
               name, first_name);

    } else if (result == 0) {

        printf("[%s] Acquired %s\n",
               name, second_name);

        printf("[%s] Processing completed\n",
               name);

        pthread_mutex_unlock(second);
        pthread_mutex_unlock(first);

        printf("[%s] Both mutexes released\n",
               name);

    } else {

        printf("[%s] Mutex error: %s\n",
               name, strerror(result));

        pthread_mutex_unlock(first);
    }

    clock_gettime(CLOCK_MONOTONIC, &end);

    printf("[%s] Execution time: %.3f ms\n",
           name, elapsed_ms(start, end));

    return NULL;
}

int main(int argc, char *argv[])
{
    pthread_t thread1, thread2;

    int id1 = 1;
    int id2 = 2;

    setvbuf(stdout, NULL, _IOLBF, 0);

    if (argc != 2) {
        printf("Usage: %s --deadlock | --prevent\n",
               argv[0]);
        return EXIT_FAILURE;
    }

    if (strcmp(argv[1], "--prevent") == 0) {
        prevent_mode = 1;
    } else if (strcmp(argv[1], "--deadlock") != 0) {
        printf("Invalid mode\n");
        return EXIT_FAILURE;
    }

    printf("\n====================================\n");
    printf("SMART IRRIGATION DEADLOCK DEMO\n");
    printf("====================================\n");

    if (prevent_mode) {
        printf("[MODE] Deadlock prevention\n");
        printf("[METHOD] Consistent lock ordering\n\n");
    } else {
        printf("[MODE] Deadlock demonstration\n");
        printf("[METHOD] Opposite lock ordering\n\n");

        if (pthread_barrier_init(
                &barrier, NULL, 2) != 0) {
            printf("Barrier initialization failed\n");
            return EXIT_FAILURE;
        }
    }

    if (pthread_create(
            &thread1, NULL, worker, &id1) != 0) {
        printf("Thread 1 creation failed\n");
        return EXIT_FAILURE;
    }

    if (pthread_create(
            &thread2, NULL, worker, &id2) != 0) {
        printf("Thread 2 creation failed\n");
        return EXIT_FAILURE;
    }

    pthread_join(thread1, NULL);
    pthread_join(thread2, NULL);

    if (!prevent_mode) {
        pthread_barrier_destroy(&barrier);
    }

    pthread_mutex_destroy(&telemetry_mutex);
    pthread_mutex_destroy(&security_mutex);

    printf("\n[RESULT] Both threads terminated\n");
    printf("[RESULT] All mutexes released\n");
    printf("[END] Demonstration completed\n");

    return EXIT_SUCCESS;
}
