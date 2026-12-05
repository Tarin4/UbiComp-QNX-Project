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
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include "irrigation_ipc.h"

/* =========================================================================
 * EXPERIMENT TOGGLE:
 * 0 = BASELINE RUN (Unbounded Priority Inversion -> Missed Deadlines)
 * 1 = QNX RESOLUTION RUN (PTHREAD_PRIO_INHERIT -> Deterministic Safe Timing)
 * ========================================================================= */
#define ENABLE_PRIO_INHERIT_FIX  0

/* Offline Simulation Toggle (Set to 0 when running alongside Tarin's broker) */
#define STANDALONE_TEST_MODE     1

/* Shared Token (Coordinate exact string with Tarin's security module) */
#define ACTUATOR_AUTH_TOKEN      "IRRIGATION_ACTUATOR_TOKEN_2026"

/* Real-Time Safety Thresholds (int32_t matching Tarin's irrigation_ipc.h) */
#define MOISTURE_DRY_THRESHOLD   30     // Turn PUMP_ON below 30%
#define MOISTURE_WET_THRESHOLD   65     // Turn PUMP_OFF above 65%
#define TANK_CRITICAL_LOW        10     // Emergency shutoff below 10%
#define HARD_DEADLINE_MS         10.0   // 10 ms Hard Real-Time Safety Budget
#define WATCHDOG_TIMEOUT_MS      200.0  // 200 ms Liveness Timeout

/* Thread Priorities (QNX SCHED_FIFO) */
#define PRIO_EMERGENCY_ACTUATOR  30
#define PRIO_WATCHDOG            25
#define PRIO_MED_FAULT_LOAD      20
#define PRIO_LOW_LOGGER          10

pthread_mutex_t pump_mutex;

typedef struct {
    int32_t  pump_status;         // PUMP_OFF (0) or PUMP_ON (1)
    int32_t  emergency_status;    // EMERGENCY_NORMAL (0) or EMERGENCY_ACTIVE (1)
    int32_t  soil_moisture;
    int32_t  water_level;
    uint32_t tx_sequence;
    uint64_t last_heartbeat_ns;
    bool     system_running;
    int      broker_coid;         // Connection ID to Tarin's irrigation_broker
} safety_context_t;

safety_context_t sys_ctx = {
    .pump_status = PUMP_OFF,
    .emergency_status = EMERGENCY_NORMAL,
    .soil_moisture = 50,
    .water_level = 80,
    .tx_sequence = 1,
    .last_heartbeat_ns = 0,
    .system_running = true,
    .broker_coid = -1
};

uint64_t get_time_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

void simulate_cpu_work_ms(int duration_ms) {
    uint64_t start = get_time_ns();
    uint64_t target_ns = (uint64_t)duration_ms * 1000000ULL;
    volatile double dummy = 1.0;
    while ((get_time_ns() - start) < target_ns) {
        dummy = dummy * 1.0001 + 0.5;
    }
}

/* Helper: Send Actuator Status Packet to Tarin's Broker using her exact CRC32 */
void send_actuator_status_to_broker(int32_t pump_st, int32_t emerg_st) {
    if (sys_ctx.broker_coid < 0) return;

    actuator_packet_t pkt;
    memset(&pkt, 0, sizeof(pkt));
    pkt.type             = MSG_ACTUATOR_STATUS;
    pkt.version          = IPC_PROTOCOL_VERSION;
    pkt.sequence         = sys_ctx.tx_sequence++;
    pkt.sender_role      = ROLE_ACTUATOR;
    pkt.pump_status      = pump_st;
    pkt.emergency_status = emerg_st;
    strncpy(pkt.auth_token, ACTUATOR_AUTH_TOKEN, AUTH_TOKEN_SIZE - 1);
    pkt.checksum         = IPC_CHECKSUM(pkt, actuator_packet_t);

    ipc_reply_t reply;
    if (MsgSend(sys_ctx.broker_coid, &pkt, sizeof(pkt), &reply, sizeof(reply)) == 0) {
        if (reply.status != IPC_SUCCESS) {
            printf("[ACTUATOR-IPC] Broker rejected status (code %d: %s)\n",
                   reply.status, reply.message);
        }
    }
}

/* =========================================================================
 * THREAD 1: Hard Real-Time Water Pump & Emergency Safety Controller (Prio 30)
 * ========================================================================= */
void* emergency_actuator_thread(void* arg) {
    printf("[ACTUATOR - Prio %d] Started.\n", PRIO_EMERGENCY_ACTUATOR);

    while (sys_ctx.system_running) {
        usleep(40000); // 40 ms control period

        uint64_t request_time = get_time_ns();
        pthread_mutex_lock(&pump_mutex);
        uint64_t acquire_time = get_time_ns();

        double response_ms = (double)(acquire_time - request_time) / 1000000.0;

        /* Safety & Automatic Irrigation Logic */
        if (sys_ctx.water_level < TANK_CRITICAL_LOW) {
            sys_ctx.pump_status = PUMP_OFF;
            sys_ctx.emergency_status = EMERGENCY_ACTIVE;
            printf("[ACTUATOR] EMERGENCY SHUTOFF! Tank low (%d%%) | Resp: %.2f ms\n",
                   sys_ctx.water_level, response_ms);
        } else if (sys_ctx.soil_moisture < MOISTURE_DRY_THRESHOLD) {
            sys_ctx.pump_status = PUMP_ON;
            sys_ctx.emergency_status = EMERGENCY_NORMAL;
            printf("[ACTUATOR] Soil Dry (%d%%) -> PUMP_ON | Resp: %.2f ms\n",
                   sys_ctx.soil_moisture, response_ms);
        } else if (sys_ctx.soil_moisture >= MOISTURE_WET_THRESHOLD) {
            sys_ctx.pump_status = PUMP_OFF;
            sys_ctx.emergency_status = EMERGENCY_NORMAL;
            printf("[ACTUATOR] Soil Optimal (%d%%) -> PUMP_OFF | Resp: %.2f ms\n",
                   sys_ctx.soil_moisture, response_ms);
        }

        /* Deadline Proof */
        if (response_ms > HARD_DEADLINE_MS) {
            printf("  >>> [DEADLINE MISSED!] Limit: %.1f ms | Actual: %.2f ms (Priority Inversion!)\n",
                   HARD_DEADLINE_MS, response_ms);
        } else {
            printf("  >>> [DEADLINE MET] Actual: %.2f ms <= %.1f ms\n",
                   response_ms, HARD_DEADLINE_MS);
        }

        int32_t current_pump = sys_ctx.pump_status;
        int32_t current_emerg = sys_ctx.emergency_status;
        pthread_mutex_unlock(&pump_mutex);

        /* Report updated pump state to Tarin's IPC Broker */
        send_actuator_status_to_broker(current_pump, current_emerg);
    }
    return NULL;
}

/* =========================================================================
 * THREAD 2: Medium-Priority Fault / Heavy Workload Thread (Prio 20)
 * ========================================================================= */
void* medium_fault_workload_thread(void* arg) {
    while (sys_ctx.system_running) {
        usleep(35000);
        printf("[MED-FAULT] Injecting 25 ms heavy CPU workload...\n");
        simulate_cpu_work_ms(25);
    }
    return NULL;
}

/* =========================================================================
 * THREAD 3: Low-Priority Diagnostic Logger (Prio 10)
 * ========================================================================= */
void* low_priority_logger_thread(void* arg) {
    while (sys_ctx.system_running) {
        pthread_mutex_lock(&pump_mutex);
        simulate_cpu_work_ms(3); // Holds mutex briefly
        pthread_mutex_unlock(&pump_mutex);
        usleep(30000);
    }
    return NULL;
}

/* =========================================================================
 * THREAD 4: Watchdog & Telemetry Poller Thread (Prio 25)
 * Polls Tarin's broker via MSG_GET_TELEMETRY (or runs standalone test)
 * ========================================================================= */
void* watchdog_and_telemetry_thread(void* arg) {
    int cycle = 0;

    while (sys_ctx.system_running) {
        usleep(50000); // 50 ms polling & watchdog check
        cycle++;

        if (sys_ctx.broker_coid >= 0) {
            ipc_request_t req;
            memset(&req, 0, sizeof(req));
            req.type        = MSG_GET_TELEMETRY;
            req.version     = IPC_PROTOCOL_VERSION;
            req.sequence    = sys_ctx.tx_sequence++;
            req.sender_role = ROLE_ACTUATOR;
            strncpy(req.auth_token, ACTUATOR_AUTH_TOKEN, AUTH_TOKEN_SIZE - 1);
            req.checksum    = IPC_CHECKSUM(req, ipc_request_t);

            telemetry_reply_t treply;
            if (MsgSend(sys_ctx.broker_coid, &req, sizeof(req), &treply, sizeof(treply)) == 0 &&
                treply.status == IPC_SUCCESS && treply.sensor_valid) {
                sys_ctx.soil_moisture     = treply.soil_moisture;
                sys_ctx.water_level       = treply.water_level;
                sys_ctx.last_heartbeat_ns = get_time_ns();
            }
        }
#if STANDALONE_TEST_MODE
        else {
            if (cycle != 12) {
                sys_ctx.last_heartbeat_ns = get_time_ns();
                sys_ctx.soil_moisture = (cycle % 2 == 0) ? 24 : 68;
                sys_ctx.water_level   = (cycle == 10) ? 8 : 75;
            } else {
                printf("[FAULT-INJECT] Simulating 250 ms IPC stall to trigger Watchdog...\n");
                usleep(250000);
            }
        }
#endif

        double elapsed_ms = (double)(get_time_ns() - sys_ctx.last_heartbeat_ns) / 1000000.0;
        if (elapsed_ms > WATCHDOG_TIMEOUT_MS) {
            printf("[WATCHDOG ALERT!] Heartbeat lost for %.1f ms! Forcing PUMP_OFF + EMERGENCY_ACTIVE\n",
                   elapsed_ms);
            sys_ctx.pump_status = PUMP_OFF;
            sys_ctx.emergency_status = EMERGENCY_ACTIVE;
        }
    }
    return NULL;
}

void create_rt_thread(pthread_t* tid, void* (*func)(void*), int priority) {
    pthread_attr_t attr;
    struct sched_param param;

    pthread_attr_init(&attr);
    pthread_attr_setinheritsched(&attr, PTHREAD_EXPLICIT_SCHED);
    pthread_attr_setschedpolicy(&attr, SCHED_FIFO);
    param.sched_priority = priority;
    pthread_attr_setschedparam(&attr, &param);

    if (pthread_create(tid, &attr, func, NULL) != 0) {
        perror("pthread_create failed (run as root on QNX)");
        exit(EXIT_FAILURE);
    }
    pthread_attr_destroy(&attr);
}

int main(void) {
    printf("=================================================================\n");
    printf(" SMART IRRIGATION ACTUATOR & SAFETY CONTROLLER (FATIMA)\n");
    printf(" Mode: %s\n", ENABLE_PRIO_INHERIT_FIX ?
           "QNX RESOLUTION (PTHREAD_PRIO_INHERIT ENABLED)" :
           "BASELINE RUN (PTHREAD_PRIO_NONE - PRIORITY INVERSION)");
    printf("=================================================================\n");

    /* Attempt to connect to Tarin's irrigation_broker */
    sys_ctx.broker_coid = name_open(BROKER_ATTACH_NAME, 0);
    if (sys_ctx.broker_coid >= 0) {
        printf("[ACTUATOR-IPC] Connected to '%s' (coid=%d)\n", BROKER_ATTACH_NAME, sys_ctx.broker_coid);
    } else {
        printf("[ACTUATOR-IPC] Broker not running yet; running in standalone simulation mode.\n");
    }

    pthread_mutexattr_t mattr;
    pthread_mutexattr_init(&mattr);
#if ENABLE_PRIO_INHERIT_FIX
    pthread_mutexattr_setprotocol(&mattr, PTHREAD_PRIO_INHERIT);
#else
    pthread_mutexattr_setprotocol(&mattr, PTHREAD_PRIO_NONE);
#endif
    pthread_mutex_init(&pump_mutex, &mattr);
    pthread_mutexattr_destroy(&mattr);

    sys_ctx.last_heartbeat_ns = get_time_ns();

    pthread_t t_actuator, t_med, t_low, t_watchdog;
    create_rt_thread(&t_low,      low_priority_logger_thread,    PRIO_LOW_LOGGER);
    create_rt_thread(&t_med,      medium_fault_workload_thread,  PRIO_MED_FAULT_LOAD);
    create_rt_thread(&t_watchdog, watchdog_and_telemetry_thread, PRIO_WATCHDOG);
    create_rt_thread(&t_actuator, emergency_actuator_thread,     PRIO_EMERGENCY_ACTUATOR);

    sleep(2);
    sys_ctx.system_running = false;

    pthread_join(t_actuator, NULL);
    pthread_join(t_med, NULL);
    pthread_join(t_low, NULL);
    pthread_join(t_watchdog, NULL);

    if (sys_ctx.broker_coid >= 0) {
        name_close(sys_ctx.broker_coid);
    }
    pthread_mutex_destroy(&pump_mutex);
    printf("=== Actuator Module Complete ===\n");
    return 0;
}
