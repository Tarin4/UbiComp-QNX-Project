
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <errno.h>
#include <time.h>
#include <unistd.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>

#include "../../../common/irrigation_ipc.h"

#define BENCHMARK_COUNT 100
#define TIMEOUT_NS UINT64_C(3000000000)

static int passed = 0;
static int failed = 0;
static uint32_t sequence = 0;

static const char *sensor_token;
static const char *actuator_token;
static const char *analytics_token;

static void result(const char *name, int success)
{
    if (success) {
        passed++;
        printf("[PASS] %s\n", name);
    } else {
        failed++;
        printf("[FAIL] %s\n", name);
    }
}

static int send_message(int coid,
                        const void *message,
                        size_t size,
                        void *reply,
                        size_t reply_size)
{
    uint64_t timeout = TIMEOUT_NS;

    if (TimerTimeout(
            CLOCK_MONOTONIC,
            _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
            NULL, &timeout, NULL) == -1) {
        perror("TimerTimeout");
        return -1;
    }

    return MsgSend(coid, message, size,
                   reply, reply_size);
}

static sensor_packet_t make_sensor(void)
{
    sensor_packet_t p;

    memset(&p, 0, sizeof(p));

    p.type = MSG_SECURE_SENSOR;
    p.version = IPC_PROTOCOL_VERSION;
    p.sequence = ++sequence;
    p.sender_role = ROLE_SENSOR;

    p.soil_moisture = 25;
    p.temperature = 30;
    p.humidity = 65;
    p.water_level = 80;

    snprintf(p.auth_token,
             sizeof(p.auth_token),
             "%s", sensor_token);

    p.checksum = IPC_CHECKSUM(p, sensor_packet_t);

    return p;
}

static actuator_packet_t make_actuator(void)
{
    actuator_packet_t p;

    memset(&p, 0, sizeof(p));

    p.type = MSG_ACTUATOR_STATUS;
    p.version = IPC_PROTOCOL_VERSION;
    p.sequence = ++sequence;
    p.sender_role = ROLE_ACTUATOR;

    p.pump_status = PUMP_ON;
    p.emergency_status = EMERGENCY_NORMAL;

    snprintf(p.auth_token,
             sizeof(p.auth_token),
             "%s", actuator_token);

    p.checksum = IPC_CHECKSUM(p, actuator_packet_t);

    return p;
}

static ipc_request_t make_request(
    uint16_t type,
    uint32_t role,
    const char *token)
{
    ipc_request_t p;

    memset(&p, 0, sizeof(p));

    p.type = type;
    p.version = IPC_PROTOCOL_VERSION;
    p.sequence = ++sequence;
    p.sender_role = role;

    snprintf(p.auth_token,
             sizeof(p.auth_token),
             "%s", token);

    p.checksum = IPC_CHECKSUM(p, ipc_request_t);

    return p;
}

static void test_sensor(
    int coid,
    const char *name,
    sensor_packet_t *packet,
    size_t size,
    int expected)
{
    ipc_reply_t reply = {0};

    int rc = send_message(
        coid, packet, size,
        &reply, sizeof(reply));

    if (rc == -1) {
        perror("MsgSend");
        result(name, 0);
        return;
    }

    printf("[REPLY] Expected=%d Actual=%d %s\n",
           expected, reply.status, reply.message);

    result(name, reply.status == expected);
}

static void test_actuator(int coid)
{
    actuator_packet_t packet = make_actuator();
    ipc_reply_t reply = {0};

    int rc = send_message(
        coid, &packet, sizeof(packet),
        &reply, sizeof(reply));

    result("Valid actuator status",
           rc == 0 &&
           reply.status == IPC_SUCCESS);

    packet.sequence = ++sequence;
    packet.emergency_status = EMERGENCY_ACTIVE;
    packet.pump_status = PUMP_ON;

    packet.checksum =
        IPC_CHECKSUM(packet, actuator_packet_t);

    rc = send_message(
        coid, &packet, sizeof(packet),
        &reply, sizeof(reply));

    result("Unsafe actuator status rejected",
           rc == 0 &&
           reply.status == IPC_INVALID_DATA);
}

static void test_telemetry(int coid)
{
    ipc_request_t request = make_request(
        MSG_GET_TELEMETRY,
        ROLE_ANALYTICS,
        analytics_token);

    telemetry_reply_t reply = {0};

    int rc = send_message(
        coid, &request, sizeof(request),
        &reply, sizeof(reply));

    int valid =
        rc == 0 &&
        reply.status == IPC_SUCCESS &&
        reply.sequence == request.sequence &&
        reply.sensor_valid &&
        reply.actuator_valid &&
        reply.soil_moisture == 25 &&
        reply.temperature == 30 &&
        reply.humidity == 65 &&
        reply.water_level == 80 &&
        reply.pump_status == PUMP_ON;

    result("Authenticated telemetry retrieval", valid);

    if (valid) {
        printf("[TELEMETRY] Moisture: %d%%\n",
               reply.soil_moisture);
        printf("[TELEMETRY] Temperature: %d C\n",
               reply.temperature);
        printf("[TELEMETRY] Humidity: %d%%\n",
               reply.humidity);
        printf("[TELEMETRY] Water level: %d%%\n",
               reply.water_level);
        printf("[TELEMETRY] Pump: %s\n",
               reply.pump_status == PUMP_ON ?
               "ON" : "OFF");
    }

    request = make_request(
        MSG_GET_TELEMETRY,
        ROLE_SENSOR,
        sensor_token);

    memset(&reply, 0, sizeof(reply));

    rc = send_message(
        coid, &request, sizeof(request),
        &reply, sizeof(reply));

    result("Unauthorized telemetry rejected",
           rc == 0 &&
           reply.status == IPC_ACCESS_DENIED);
}

static void test_heartbeat(int coid)
{
    ipc_request_t request = make_request(
        MSG_HEARTBEAT,
        ROLE_ANALYTICS,
        analytics_token);

    ipc_reply_t reply = {0};

    int rc = send_message(
        coid, &request, sizeof(request),
        &reply, sizeof(reply));

    result("Authenticated heartbeat",
           rc == 0 &&
           reply.status == IPC_SUCCESS &&
           reply.sequence == request.sequence);
}

static void test_legacy(int coid)
{
    sensor_msg_t old_packet = {0};
    ipc_reply_t reply = {0};

    old_packet.type = MSG_SENSOR_DATA;
    old_packet.soil_moisture = 25;

    int rc = send_message(
        coid, &old_packet, sizeof(old_packet),
        &reply, sizeof(reply));

    result("Unauthenticated legacy message rejected",
           rc == 0 &&
           reply.status == IPC_ACCESS_DENIED);
}

static void test_event(int coid)
{
    int chid = -1;
    int pulse_coid = -1;
    int registered = 0;
    int success = 0;
    int publisher = -1;

    ipc_event_request_t request;
    ipc_reply_t reply = {0};
    struct _pulse pulse;
    uint64_t timeout = TIMEOUT_NS;

    memset(&request, 0, sizeof(request));

    chid = ChannelCreate(0);

    if (chid == -1) {
        perror("ChannelCreate");
        goto cleanup;
    }

    pulse_coid = ConnectAttach(
        0, 0, chid, _NTO_SIDE_CHANNEL, 0);

    if (pulse_coid == -1) {
        perror("ConnectAttach");
        goto cleanup;
    }

    request.request = make_request(
        MSG_REGISTER_EVENT,
        ROLE_ANALYTICS,
        analytics_token);

    SIGEV_PULSE_INIT(
        &request.event,
        pulse_coid,
        SIGEV_PULSE_PRIO_INHERIT,
        PULSE_TELEMETRY_READY,
        1);

    if (MsgRegisterEvent(
            &request.event, coid) == -1) {
        perror("MsgRegisterEvent");
        goto cleanup;
    }

    registered = 1;

    if (send_message(
            coid, &request, sizeof(request),
            &reply, sizeof(reply)) == -1) {
        perror("Event registration");
        goto cleanup;
    }

    if (reply.status != IPC_SUCCESS) {
        printf("[EVENT] Registration rejected: %s\n",
               reply.message);
        goto cleanup;
    }

    printf("[EVENT] Registration accepted\n");

    publisher = name_open(BROKER_ATTACH_NAME, 0);

    if (publisher == -1) {
        perror("Publisher connection");
        goto cleanup;
    }

    sensor_packet_t sensor = make_sensor();

    if (send_message(
            publisher, &sensor, sizeof(sensor),
            &reply, sizeof(reply)) == -1 ||
        reply.status != IPC_SUCCESS) {
        printf("[EVENT] Sensor publication failed\n");
        goto cleanup;
    }

    if (TimerTimeout(
            CLOCK_MONOTONIC,
            _NTO_TIMEOUT_RECEIVE,
            NULL, &timeout, NULL) == -1) {
        perror("Event timeout");
        goto cleanup;
    }

    if (MsgReceivePulse(
            chid, &pulse,
            sizeof(pulse), NULL) == -1) {
        perror("MsgReceivePulse");
        goto cleanup;
    }

    printf("[EVENT] Pulse received: code=%d\n",
           pulse.code);

    success =
        pulse.code == PULSE_TELEMETRY_READY &&
        pulse.value.sival_int == 1;

cleanup:

    if (publisher != -1)
        name_close(publisher);

    if (registered)
        MsgUnregisterEvent(&request.event);

    if (pulse_coid != -1)
        ConnectDetach(pulse_coid);

    if (chid != -1)
        ChannelDestroy(chid);

    result("Asynchronous QNX event received", success);
}

static double elapsed_us(
    const struct timespec *start,
    const struct timespec *end)
{
    return
        (double)(end->tv_sec - start->tv_sec)
        * 1000000.0 +
        (double)(end->tv_nsec - start->tv_nsec)
        / 1000.0;
}

static void benchmark(int coid)
{
    double minimum = 0;
    double maximum = 0;
    double total = 0;

    int completed = 0;

    printf("\n=== IPC LATENCY BENCHMARK ===\n");

    for (int i = 0; i < BENCHMARK_COUNT; i++) {
        sensor_packet_t packet = make_sensor();
        ipc_reply_t reply = {0};

        struct timespec start;
        struct timespec end;

        if (clock_gettime(
                CLOCK_MONOTONIC, &start) == -1)
            break;

        int rc = send_message(
            coid, &packet, sizeof(packet),
            &reply, sizeof(reply));

        if (clock_gettime(
                CLOCK_MONOTONIC, &end) == -1)
            break;

        if (rc == -1 ||
            reply.status != IPC_SUCCESS ||
            reply.sequence != packet.sequence)
            break;

        double latency = elapsed_us(&start, &end);

        if (completed == 0 || latency < minimum)
            minimum = latency;

        if (completed == 0 || latency > maximum)
            maximum = latency;

        total += latency;
        completed++;
    }

    printf("[TIMING] Samples: %d\n", completed);

    if (completed > 0) {
        printf("[TIMING] Minimum: %.3f us\n", minimum);
        printf("[TIMING] Average: %.3f us\n",
               total / completed);
        printf("[TIMING] Maximum observed: %.3f us\n",
               maximum);
    }

    result("IPC benchmark completed",
           completed == BENCHMARK_COUNT);
}

static int usable_token(const char *token)
{
    return token &&
           token[0] &&
           strlen(token) < AUTH_TOKEN_SIZE;
}

int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    sensor_token =
        getenv("IRRIGATION_SENSOR_TOKEN");

    actuator_token =
        getenv("IRRIGATION_ACTUATOR_TOKEN");

    analytics_token =
        getenv("IRRIGATION_ANALYTICS_TOKEN");

    if (!usable_token(sensor_token) ||
        !usable_token(actuator_token) ||
        !usable_token(analytics_token)) {

        fprintf(stderr,
                "[CLIENT] Missing authentication tokens\n");

        return EXIT_FAILURE;
    }

    printf("=== IRRIGATION SECURITY TESTS ===\n");

    result("CRC32 standard self-test",
           ipc_crc32("123456789", 9) ==
           UINT32_C(0xCBF43926));

    int coid = name_open(BROKER_ATTACH_NAME, 0);

    if (coid == -1) {
        perror("name_open");
        return EXIT_FAILURE;
    }

    printf("[CLIENT] Connected to secure broker\n");

    sensor_packet_t p = make_sensor();

    test_sensor(
        coid, "Valid authenticated sensor",
        &p, sizeof(p), IPC_SUCCESS);

    p = make_sensor();

    snprintf(p.auth_token,
             sizeof(p.auth_token),
             "%s", "deliberately_wrong_token");

    p.checksum = IPC_CHECKSUM(p, sensor_packet_t);

    test_sensor(
        coid, "Invalid authentication token",
        &p, sizeof(p), IPC_INVALID_TOKEN);

    p = make_sensor();
    p.sender_role = ROLE_ANALYTICS;

    snprintf(p.auth_token,
             sizeof(p.auth_token),
             "%s", analytics_token);

    p.checksum = IPC_CHECKSUM(p, sensor_packet_t);

    test_sensor(
        coid, "Unauthorized sender role",
        &p, sizeof(p), IPC_ACCESS_DENIED);

    p = make_sensor();
    p.checksum ^= UINT32_C(1);

    test_sensor(
        coid, "Corrupted checksum",
        &p, sizeof(p), IPC_INVALID_CHECKSUM);

    p = make_sensor();
    p.version = IPC_PROTOCOL_VERSION + 1;

    p.checksum = IPC_CHECKSUM(p, sensor_packet_t);

    test_sensor(
        coid, "Invalid protocol version",
        &p, sizeof(p), IPC_INVALID_VERSION);

    p = make_sensor();
    p.soil_moisture = 150;

    p.checksum = IPC_CHECKSUM(p, sensor_packet_t);

    test_sensor(
        coid, "Invalid soil moisture",
        &p, sizeof(p), IPC_INVALID_DATA);

    p = make_sensor();

    test_sensor(
        coid, "Incorrect packet length",
        &p, sizeof(p) - 1, IPC_INVALID_DATA);

    test_legacy(coid);
    test_actuator(coid);
    test_telemetry(coid);
    test_heartbeat(coid);
    benchmark(coid);

    test_event(coid);

    name_close(coid);

    printf("\n=== TEST SUMMARY ===\n");
    printf("Passed: %d\n", passed);
    printf("Failed: %d\n", failed);
    printf("[CLIENT] Connection closed\n");

    return failed == 0 ?
           EXIT_SUCCESS : EXIT_FAILURE;
}


