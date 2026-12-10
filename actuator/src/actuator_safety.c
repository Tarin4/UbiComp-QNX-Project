#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sched.h>
#include <time.h>
#include <errno.h>
#include <stdatomic.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include "irrigation_ipc.h"

#define NS_MS UINT64_C(1000000)
#define DEADLINE_MS 10.0
#define WATCHDOG_NS ((uint64_t)SENSOR_STALE_MS * NS_MS)

static pthread_mutex_t pump_mutex;
static pthread_cond_t state_changed = PTHREAD_COND_INITIALIZER;
static atomic_bool running = true;
static bool connected_mode, inherit;
static const char *token;

static struct {
    int32_t moisture, water, pump, emergency;
    uint64_t heartbeat;
    uint64_t last_sample_id;
    unsigned generation;
    bool valid;
} state = { .pump = PUMP_OFF, .emergency = EMERGENCY_ACTIVE };

static uint64_t now_ns(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) abort();
    return (uint64_t)ts.tv_sec * UINT64_C(1000000000) + ts.tv_nsec;
}

static void check(int rc, const char *what) {
    if (rc) { fprintf(stderr, "%s: %s\n", what, strerror(rc)); exit(EXIT_FAILURE); }
}

static void busy_ms(unsigned ms) {
    /* CPU time rather than wall time: preemption does not finish the work. */
    struct timespec ts;
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) != 0) abort();
    uint64_t start = (uint64_t)ts.tv_sec * UINT64_C(1000000000) + ts.tv_nsec;
    uint64_t elapsed;
    do {
        if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) != 0) abort();
        elapsed = (uint64_t)ts.tv_sec * UINT64_C(1000000000) + ts.tv_nsec - start;
    } while (elapsed < ms * NS_MS);
}

static bool stale(uint64_t t) {
    return !state.valid || (t >= state.heartbeat && (t - state.heartbeat) > WATCHDOG_NS);
}

static bool publish_input(int32_t moisture, int32_t water, uint64_t sample_id, uint64_t sample_ns) {
    uint64_t now = now_ns();
    if (sample_id == 0) return false;
    if (sample_ns > 0 && now > sample_ns && (now - sample_ns) > WATCHDOG_NS) return false;

    bool accepted = false;
    pthread_mutex_lock(&pump_mutex);
    if (!state.valid || sample_id != state.last_sample_id) {
        state.moisture = moisture;
        state.water = water;
        state.last_sample_id = sample_id;
        state.heartbeat = (sample_ns > 0 && sample_ns <= now) ? sample_ns : now;
        state.valid = true;
        ++state.generation;
        pthread_cond_signal(&state_changed);
        accepted = true;
    }
    pthread_mutex_unlock(&pump_mutex);
    return accepted;
}

static void *controller(void *arg) {
    (void)arg;
    unsigned samples = 0, misses = 0;
    double worst = 0;
    while (atomic_load(&running)) {
        usleep(40000);
        uint64_t start = now_ns();
        pthread_mutex_lock(&pump_mutex);
        uint64_t acquired = now_ns();
        if (stale(acquired) || state.water < 10) {
            state.pump = PUMP_OFF;
            state.emergency = EMERGENCY_ACTIVE;
        } else {
            state.emergency = EMERGENCY_NORMAL;
            if (state.moisture < 30) state.pump = PUMP_ON;
            else if (state.moisture >= 65) state.pump = PUMP_OFF;
        }
        int pump = state.pump, emergency = state.emergency;
        ++state.generation;
        pthread_cond_signal(&state_changed);
        pthread_mutex_unlock(&pump_mutex);
        double response = (now_ns() - start) / 1e6;
        double wait = (acquired - start) / 1e6;
        if (response > worst) worst = response;
        ++samples;
        if (response > DEADLINE_MS) ++misses;
        printf("[CONTROL] t=%llu ms pump=%d emergency=%d lock=%.3f ms response=%.3f ms %s\n",
               (unsigned long long)(start / NS_MS), pump, emergency, wait, response,
               response > DEADLINE_MS ? "DEADLINE_MISSED" : "DEADLINE_MET");
    }
    printf("[SUMMARY] samples=%u misses=%u max_observed_response_ms=%.3f\n", samples, misses, worst);
    return NULL;
}

static void *watchdog(void *arg) {
    (void)arg;
    bool reported = false;
    while (atomic_load(&running)) {
        usleep(20000);
        pthread_mutex_lock(&pump_mutex);
        bool lost = stale(now_ns());
        if (lost) {
            state.pump = PUMP_OFF;
            state.emergency = EMERGENCY_ACTIVE;
            ++state.generation;
            pthread_cond_signal(&state_changed);
        }
        pthread_mutex_unlock(&pump_mutex);
        if (lost && !reported) puts("[WATCHDOG] Input stale (>2500 ms): pump forced OFF");
        if (!lost && reported) puts("[WATCHDOG] Fresh input restored");
        reported = lost;
    }
    return NULL;
}

static void *medium_load(void *arg) {
    (void)arg;
    while (atomic_load(&running)) { usleep(35000); busy_ms(25); }
    return NULL;
}

static void *low_logger(void *arg) {
    (void)arg;
    while (atomic_load(&running)) {
        pthread_mutex_lock(&pump_mutex);
        busy_ms(3);
        pthread_mutex_unlock(&pump_mutex);
        usleep(30000);
    }
    return NULL;
}

static int timed_send(int coid, const void *msg, size_t len, void *reply, size_t rlen) {
    uint64_t timeout = 80 * NS_MS;
    if (TimerTimeout(CLOCK_MONOTONIC, _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                     NULL, &timeout, NULL) == -1) return -1;
    return MsgSend(coid, msg, len, reply, rlen);
}

static void *input_worker(void *arg) {
    (void)arg;
    unsigned cycle = 0;
    uint64_t sim_sample_id = 0;
    uint64_t last_logged_stale_id = 0;
    uint32_t sequence = 1;
    int coid = -1;
    while (atomic_load(&running)) {
        usleep(50000);
        if (!connected_mode) {
            ++cycle;
            /* Simulate 1 s sensor period (every 20 cycles) and a 2800 ms outage (cycles 40..95) */
            unsigned phase = cycle % 120;
            if (phase >= 40 && phase <= 95) continue;
            if (phase % 20 == 1) {
                ++sim_sample_id;
                int32_t sim_moisture = (phase < 40) ? 24 : 68;
                int32_t sim_water = (phase >= 100) ? 8 : 75;
                publish_input(sim_moisture, sim_water, sim_sample_id, now_ns());
            }
            continue;
        }
        if (coid < 0) {
            coid = name_open(BROKER_ATTACH_NAME, 0);
            if (coid < 0) { perror("[IPC] name_open"); usleep(500000); continue; }
            puts("[IPC] Broker connected");
        }
        ipc_request_t req = {0};
        req.type = MSG_GET_TELEMETRY;
        req.version = IPC_PROTOCOL_VERSION;
        req.sequence = sequence++;
        req.sender_role = ROLE_ACTUATOR;
        snprintf(req.auth_token, sizeof(req.auth_token), "%s", token);
        req.checksum = IPC_CHECKSUM(req, ipc_request_t);
        telemetry_reply_t reply = {0};
        if (timed_send(coid, &req, sizeof(req), &reply, sizeof(reply)) != 0) {
            perror("[IPC] telemetry MsgSend"); name_close(coid); coid = -1; continue;
        }
        if (reply.status == IPC_SUCCESS && reply.sequence == req.sequence && reply.sensor_valid &&
            reply.soil_moisture >= MOISTURE_MIN && reply.soil_moisture <= MOISTURE_MAX &&
            reply.water_level >= WATER_LEVEL_MIN && reply.water_level <= WATER_LEVEL_MAX) {
            if (!publish_input(reply.soil_moisture, reply.water_level,
                               reply.sensor_sample_id, reply.sensor_sample_ns) &&
                reply.sensor_sample_id != last_logged_stale_id) {
                last_logged_stale_id = reply.sensor_sample_id;
                printf("[IPC] Ignoring cached/stale sensor_sample_id=%llu\n",
                       (unsigned long long)reply.sensor_sample_id);
            }
        } else {
            printf("[IPC] telemetry unavailable: status=%d sensor_valid=%d\n", reply.status, reply.sensor_valid);
        }
    }
    if (coid >= 0) name_close(coid);
    return NULL;
}

static void *status_worker(void *arg) {
    (void)arg;
    unsigned seen = 0;
    uint32_t sequence = 1;
    int coid = -1;
    while (atomic_load(&running)) {
        pthread_mutex_lock(&pump_mutex);
        while (atomic_load(&running) && seen == state.generation)
            pthread_cond_wait(&state_changed, &pump_mutex);
        seen = state.generation;
        int pump = state.pump, emergency = state.emergency;
        pthread_mutex_unlock(&pump_mutex);
        if (!atomic_load(&running)) break;
        if (!connected_mode) continue;
        if (coid < 0) {
            coid = name_open(BROKER_ATTACH_NAME, 0);
            if (coid < 0) { perror("[STATUS] name_open"); usleep(500000); continue; }
        }
        actuator_packet_t pkt = {0};
        pkt.type = MSG_ACTUATOR_STATUS;
        pkt.version = IPC_PROTOCOL_VERSION;
        pkt.sequence = sequence++;
        pkt.sender_role = ROLE_ACTUATOR;
        pkt.pump_status = pump;
        pkt.emergency_status = emergency;
        snprintf(pkt.auth_token, sizeof(pkt.auth_token), "%s", token);
        pkt.checksum = IPC_CHECKSUM(pkt, actuator_packet_t);
        ipc_reply_t reply = {0};
        if (timed_send(coid, &pkt, sizeof(pkt), &reply, sizeof(reply)) != 0) {
            perror("[STATUS] MsgSend"); name_close(coid); coid = -1;
        } else {
            printf("[STATUS] seq=%u broker_status=%d %.64s\n", pkt.sequence, reply.status, reply.message);
        }
    }
    if (coid >= 0) name_close(coid);
    return NULL;
}

static void start_thread(pthread_t *tid, void *(*fn)(void *), int priority) {
    pthread_attr_t attr;
    struct sched_param p = { .sched_priority = priority };
    check(pthread_attr_init(&attr), "attr_init");
    check(pthread_attr_setinheritsched(&attr, PTHREAD_EXPLICIT_SCHED), "inheritsched");
    check(pthread_attr_setschedpolicy(&attr, SCHED_FIFO), "setschedpolicy");
    check(pthread_attr_setschedparam(&attr, &p), "setschedparam");
    check(pthread_create(tid, &attr, fn, NULL), "pthread_create (check QNX scheduling permissions)");
    check(pthread_attr_destroy(&attr), "attr_destroy");
}

int main(int argc, char **argv) {
    unsigned duration = 30;
    if (argc > 4 || (argc > 1 && strcmp(argv[1], "standalone") && strcmp(argv[1], "connected")) ||
        (argc > 2 && strcmp(argv[2], "baseline") && strcmp(argv[2], "inherit"))) {
        fprintf(stderr, "Usage: %s [standalone|connected] [baseline|inherit] [seconds]\n", argv[0]); return 1;
    }
    connected_mode = argc > 1 && !strcmp(argv[1], "connected");
    inherit = argc > 2 && !strcmp(argv[2], "inherit");
    if (argc > 3) {
        char *end; long n = strtol(argv[3], &end, 10);
        if (*end || n < 1 || n > 3600) { fputs("Duration must be 1-3600 seconds\n", stderr); return 1; }
        duration = (unsigned)n;
    }
    if (connected_mode) {
        token = getenv("IRRIGATION_ACTUATOR_TOKEN");
        if (!token || !*token || strlen(token) >= AUTH_TOKEN_SIZE) {
            fputs("Set IRRIGATION_ACTUATOR_TOKEN to the broker's matching token\n", stderr); return 1;
        }
    }
    setvbuf(stdout, NULL, _IOLBF, 0);
    pthread_mutexattr_t attr;
    check(pthread_mutexattr_init(&attr), "mutexattr_init");
    check(pthread_mutexattr_setprotocol(&attr, inherit ? PTHREAD_PRIO_INHERIT : PTHREAD_PRIO_NONE), "mutex protocol");
    check(pthread_mutex_init(&pump_mutex, &attr), "mutex_init");
    check(pthread_mutexattr_destroy(&attr), "mutexattr_destroy");
    printf("[START] mode=%s experiment=%s duration=%u s\n", connected_mode ? "connected" : "standalone", inherit ? "inherit" : "baseline", duration);
    pthread_t threads[6];
    start_thread(&threads[0], low_logger, 10);
    start_thread(&threads[1], medium_load, 20);
    start_thread(&threads[2], watchdog, 25);
    start_thread(&threads[3], controller, 30);
    start_thread(&threads[4], input_worker, 15);
    start_thread(&threads[5], status_worker, 12);
    sleep(duration);
    atomic_store(&running, false);
    pthread_mutex_lock(&pump_mutex);
    state.pump = PUMP_OFF; state.emergency = EMERGENCY_ACTIVE;
    pthread_cond_broadcast(&state_changed);
    pthread_mutex_unlock(&pump_mutex);
    for (int i = 0; i < 6; ++i) check(pthread_join(threads[i], NULL), "pthread_join");
    pthread_cond_destroy(&state_changed);
    pthread_mutex_destroy(&pump_mutex);
    puts("[END] Actuator test complete");
    return 0;
}
