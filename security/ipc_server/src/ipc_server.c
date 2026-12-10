

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <time.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include <sys/iomsg.h>

#include "../../../common/irrigation_ipc.h"

#define MAX_SUBSCRIBERS 32
#define ACTUATOR_STALE_SECONDS 10

typedef union {
    struct _pulse pulse;
    uint16_t type;
    sensor_packet_t sensor;
    actuator_packet_t actuator;
    ipc_request_t request;
    ipc_event_request_t event_request;
} receive_buffer_t;

typedef struct {
    int active;
    int scoid;
    rcvid_t rcvid;
    struct sigevent event;
} subscriber_t;

static subscriber_t subscribers[MAX_SUBSCRIBERS];
static telemetry_reply_t telemetry;
static struct timespec actuator_time;
static int sensor_scoid = -1;

static const char *role_token(uint32_t role)
{
    switch (role) {
        case ROLE_SENSOR:
            return getenv("IRRIGATION_SENSOR_TOKEN");
        case ROLE_ACTUATOR:
            return getenv("IRRIGATION_ACTUATOR_TOKEN");
        case ROLE_ANALYTICS:
            return getenv("IRRIGATION_ANALYTICS_TOKEN");
        default:
            return NULL;
    }
}

static int credentials_ready(void)
{
    const char *sensor = role_token(ROLE_SENSOR);
    const char *actuator = role_token(ROLE_ACTUATOR);
    const char *analytics = role_token(ROLE_ANALYTICS);

    if (!sensor || !actuator || !analytics)
        return 0;

    if (!sensor[0] || !actuator[0] || !analytics[0])
        return 0;

    if (strlen(sensor) >= AUTH_TOKEN_SIZE ||
        strlen(actuator) >= AUTH_TOKEN_SIZE ||
        strlen(analytics) >= AUTH_TOKEN_SIZE)
        return 0;

    return strcmp(sensor, actuator) != 0 &&
           strcmp(sensor, analytics) != 0 &&
           strcmp(actuator, analytics) != 0;
}

static const char *status_text(int status)
{
    switch (status) {
        case IPC_SUCCESS:          return "ACCEPTED";
        case IPC_INVALID_TOKEN:    return "INVALID_TOKEN";
        case IPC_INVALID_CHECKSUM: return "INVALID_CHECKSUM";
        case IPC_ACCESS_DENIED:    return "ACCESS_DENIED";
        case IPC_INVALID_DATA:     return "INVALID_DATA";
        case IPC_NO_DATA:          return "NO_DATA";
        case IPC_INVALID_VERSION:  return "INVALID_VERSION";
        case IPC_EVENT_ERROR:      return "EVENT_ERROR";
        default:                   return "UNKNOWN_ERROR";
    }
}

static int reply_status(rcvid_t rcvid, uint32_t sequence, int status)
{
    ipc_reply_t reply = {0};

    reply.status = status;
    reply.sequence = sequence;
    snprintf(reply.message, sizeof(reply.message), "%s", status_text(status));

    printf("[SECURITY] Sequence %u: %s\n",
           (unsigned)sequence, reply.message);

    if (MsgReply(rcvid, EOK, &reply, sizeof(reply)) == -1) {
        perror("MsgReply");
        return -1;
    }

    return 0;
}

static int validate_common(uint16_t version, uint32_t role,
                           uint32_t required_role, const char *token,
                           uint32_t received_crc, uint32_t calculated_crc)
{
    if (version != IPC_PROTOCOL_VERSION)
        return IPC_INVALID_VERSION;

    const char *expected = role_token(role);

    if (!expected || (required_role != 0 && role != required_role))
        return IPC_ACCESS_DENIED;

    if (!memchr(token, '\0', AUTH_TOKEN_SIZE) ||
        strcmp(expected, token) != 0)
        return IPC_INVALID_TOKEN;

    if (received_crc != calculated_crc)
        return IPC_INVALID_CHECKSUM;

    return IPC_SUCCESS;
}

static int validate_sensor(const sensor_packet_t *packet)
{
    int status = validate_common(
        packet->version, packet->sender_role, ROLE_SENSOR,
        packet->auth_token, packet->checksum,
        ipc_crc32(packet, offsetof(sensor_packet_t, checksum))
    );

    if (status != IPC_SUCCESS)
        return status;

    if (packet->soil_moisture < MOISTURE_MIN ||
        packet->soil_moisture > MOISTURE_MAX ||
        packet->humidity < HUMIDITY_MIN ||
        packet->humidity > HUMIDITY_MAX ||
        packet->water_level < WATER_LEVEL_MIN ||
        packet->water_level > WATER_LEVEL_MAX ||
        packet->temperature < -40 ||
        packet->temperature > 85)
        return IPC_INVALID_DATA;

    return IPC_SUCCESS;
}

static int validate_actuator(const actuator_packet_t *packet)
{
    int status = validate_common(
        packet->version, packet->sender_role, ROLE_ACTUATOR,
        packet->auth_token, packet->checksum,
        ipc_crc32(packet, offsetof(actuator_packet_t, checksum))
    );

    if (status != IPC_SUCCESS)
        return status;

    if ((packet->pump_status != PUMP_OFF && packet->pump_status != PUMP_ON) ||
        (packet->emergency_status != EMERGENCY_NORMAL &&
         packet->emergency_status != EMERGENCY_ACTIVE) ||
        (packet->emergency_status == EMERGENCY_ACTIVE &&
         packet->pump_status == PUMP_ON))
        return IPC_INVALID_DATA;

    return IPC_SUCCESS;
}

static int validate_request(const ipc_request_t *request, uint32_t required_role)
{
    return validate_common(
        request->version, request->sender_role, required_role,
        request->auth_token, request->checksum,
        ipc_crc32(request, offsetof(ipc_request_t, checksum))
    );
}

static int correct_length(const struct _msg_info *info, size_t expected)
{
    return info->msglen == (int64_t)expected &&
           info->srcmsglen == (int64_t)expected;
}

static void remove_subscribers(int scoid)
{
    for (int i = 0; i < MAX_SUBSCRIBERS; ++i) {
        if (subscribers[i].active && subscribers[i].scoid == scoid)
            memset(&subscribers[i], 0, sizeof(subscribers[i]));
    }
}

static int register_subscriber(rcvid_t rcvid, int scoid,
                               const struct sigevent *event)
{
    int slot = -1;

    if (MsgVerifyEvent(rcvid, event) == -1)
        return IPC_EVENT_ERROR;

    for (int i = 0; i < MAX_SUBSCRIBERS; ++i) {
        if (subscribers[i].active && subscribers[i].scoid == scoid) {
            slot = i;
            break;
        }

        if (!subscribers[i].active && slot == -1)
            slot = i;
    }

    if (slot == -1)
        return IPC_EVENT_ERROR;

    subscribers[slot].active = 1;
    subscribers[slot].scoid = scoid;
    subscribers[slot].rcvid = rcvid;
    subscribers[slot].event = *event;

    return IPC_SUCCESS;
}

static void notify_subscribers(void)
{
    for (int i = 0; i < MAX_SUBSCRIBERS; ++i) {
        if (!subscribers[i].active)
            continue;

        if (MsgDeliverEvent(subscribers[i].rcvid, &subscribers[i].event) == -1) {
            perror("[EVENT] Delivery failed");
            memset(&subscribers[i], 0, sizeof(subscribers[i]));
        } else {
            printf("[EVENT] Notification delivered\n");
        }
    }
}

static uint64_t monotonic_ns(void)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) == -1)
        return 0;

    return (uint64_t)now.tv_sec * UINT64_C(1000000000) +
           (uint64_t)now.tv_nsec;
}

static int actuator_data_stale(void)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) == -1)
        return 1;

    double age = (double)(now.tv_sec - actuator_time.tv_sec) +
                 (double)(now.tv_nsec - actuator_time.tv_nsec) / 1e9;

    return age > ACTUATOR_STALE_SECONDS;
}

static void store_sensor(const sensor_packet_t *packet)
{
    telemetry.soil_moisture = packet->soil_moisture;
    telemetry.temperature = packet->temperature;
    telemetry.humidity = packet->humidity;
    telemetry.water_level = packet->water_level;
    telemetry.sensor_sample_ns = monotonic_ns();
    telemetry.sensor_valid = telemetry.sensor_sample_ns != 0;
    ++telemetry.sensor_sample_id;

    printf("[SENSOR] sample=%llu source_seq=%u Moisture=%d%% "
           "Temperature=%dC Humidity=%d%% Water=%d%%\n",
           (unsigned long long)telemetry.sensor_sample_id,
           (unsigned)packet->sequence, packet->soil_moisture,
           packet->temperature, packet->humidity, packet->water_level);
}

static void store_actuator(const actuator_packet_t *packet)
{
    telemetry.pump_status = packet->pump_status;
    telemetry.emergency_status = packet->emergency_status;
    telemetry.actuator_valid =
        clock_gettime(CLOCK_MONOTONIC, &actuator_time) == 0;

    printf("[ACTUATOR] Pump=%s Emergency=%s\n",
           packet->pump_status == PUMP_ON ? "ON" : "OFF",
           packet->emergency_status == EMERGENCY_ACTIVE ? "ACTIVE" : "NORMAL");
}

static void reply_telemetry(rcvid_t rcvid, uint32_t sequence, int status)
{
    telemetry_reply_t reply = {0};

    if (status == IPC_SUCCESS) {
        reply = telemetry;

        uint64_t now = monotonic_ns();
        if (reply.sensor_valid &&
            (now < reply.sensor_sample_ns ||
             now - reply.sensor_sample_ns >
                 UINT64_C(1000000) * SENSOR_STALE_MS))
            reply.sensor_valid = 0;

        if (reply.actuator_valid && actuator_data_stale())
            reply.actuator_valid = 0;

        if (!reply.sensor_valid) {
            reply.sensor_sample_id = 0;
            reply.sensor_sample_ns = 0;
            reply.soil_moisture = 0;
            reply.temperature = 0;
            reply.humidity = 0;
            reply.water_level = 0;
        }

        if (!reply.actuator_valid) {
            reply.pump_status = 0;
            reply.emergency_status = 0;
        }

        if (!reply.sensor_valid && !reply.actuator_valid)
            status = IPC_NO_DATA;
    }

    reply.status = status;
    reply.sequence = sequence;

    if (MsgReply(rcvid, EOK, &reply, sizeof(reply)) == -1)
        perror("MsgReply telemetry");

    printf("[TELEMETRY] %s\n", status_text(status));
}

int main(void)
{
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (!credentials_ready()) {
        fprintf(stderr, "[SECURITY] Missing or invalid role tokens\n");
        return EXIT_FAILURE;
    }

    if (ipc_crc32("123456789", 9) != UINT32_C(0xCBF43926)) {
        fprintf(stderr, "[CRC32] Self-test FAILED\n");
        return EXIT_FAILURE;
    }

    printf("[CRC32] Self-test PASSED\n");

    name_attach_t *attach = name_attach(NULL, BROKER_ATTACH_NAME, 0);
    if (!attach) {
        perror("name_attach");
        return EXIT_FAILURE;
    }

    printf("[IPC] Secure irrigation broker started\n");
    printf("[IPC] Server name: %s\n", BROKER_ATTACH_NAME);
    printf("[IPC] PID: %d\n", (int)getpid());
    printf("[SECURITY] Authentication enabled\n");
    printf("[SECURITY] CRC32 verification enabled\n");
    printf("[SECURITY] Role-based access enabled\n");
    printf("[TELEMETRY] Storage initialized\n");
    printf("[EVENT] Subscription service ready\n");
    printf("[IPC] Waiting for messages...\n");

    while (1) {
        receive_buffer_t buffer = {0};
        struct _msg_info info = {0};
        int status;
        rcvid_t rcvid = MsgReceive(attach->chid, &buffer, sizeof(buffer), &info);

        if (rcvid == -1) {
            if (errno == EINTR)
                continue;

            perror("MsgReceive");
            break;
        }

        if (rcvid == 0) {
            switch (buffer.pulse.code) {
                case _PULSE_CODE_DISCONNECT:
                    remove_subscribers(buffer.pulse.scoid);
                    if (sensor_scoid == buffer.pulse.scoid)
                        sensor_scoid = -1;
                    ConnectDetach(buffer.pulse.scoid);
                    printf("[IPC] Client disconnected\n");
                    break;

                case PULSE_SENSOR_ANOMALY:
                    if (sensor_scoid == buffer.pulse.scoid)
                        printf("[ANOMALY] Sensor pulse received, tick=%d\n",
                               buffer.pulse.value.sival_int);
                    break;

                case _PULSE_CODE_UNBLOCK:
                    printf("[IPC] Unblock requested\n");
                    break;

                default:
                    break;
            }

            continue;
        }

        if (info.msglen < (int)sizeof(uint16_t)) {
            MsgError(rcvid, EINVAL);
            continue;
        }

        if (buffer.type == _IO_CONNECT) {
            MsgReply(rcvid, EOK, NULL, 0);
            continue;
        }

        switch (buffer.type) {
            case MSG_SECURE_SENSOR:
                if (!correct_length(&info, sizeof(sensor_packet_t))) {
                    reply_status(rcvid, 0, IPC_INVALID_DATA);
                    break;
                }

                status = validate_sensor(&buffer.sensor);
                if (status == IPC_SUCCESS) {
                    sensor_scoid = info.scoid;
                    store_sensor(&buffer.sensor);
                }

                reply_status(rcvid, buffer.sensor.sequence, status);
                if (status == IPC_SUCCESS)
                    notify_subscribers();
                break;

            case MSG_ACTUATOR_STATUS:
                if (!correct_length(&info, sizeof(actuator_packet_t))) {
                    reply_status(rcvid, 0, IPC_INVALID_DATA);
                    break;
                }

                status = validate_actuator(&buffer.actuator);
                if (status == IPC_SUCCESS)
                    store_actuator(&buffer.actuator);

                reply_status(rcvid, buffer.actuator.sequence, status);
                if (status == IPC_SUCCESS)
                    notify_subscribers();
                break;

            case MSG_GET_TELEMETRY:
                if (!correct_length(&info, sizeof(ipc_request_t))) {
                    reply_telemetry(rcvid, 0, IPC_INVALID_DATA);
                    break;
                }

                status = IPC_ACCESS_DENIED;
                if (buffer.request.sender_role == ROLE_ACTUATOR ||
                    buffer.request.sender_role == ROLE_ANALYTICS)
                    status = validate_request(&buffer.request, 0);

                reply_telemetry(rcvid, buffer.request.sequence, status);
                break;

            case MSG_REGISTER_EVENT:
                if (!correct_length(&info, sizeof(ipc_event_request_t))) {
                    reply_status(rcvid, 0, IPC_INVALID_DATA);
                    break;
                }

                status = validate_request(&buffer.event_request.request,
                                          ROLE_ANALYTICS);

                if (status == IPC_SUCCESS)
                    status = register_subscriber(rcvid, info.scoid,
                                                 &buffer.event_request.event);

                if (reply_status(rcvid, buffer.event_request.request.sequence,
                                 status) == -1 && status == IPC_SUCCESS)
                    remove_subscribers(info.scoid);
                break;

            case MSG_HEARTBEAT:
                if (!correct_length(&info, sizeof(ipc_request_t))) {
                    reply_status(rcvid, 0, IPC_INVALID_DATA);
                    break;
                }

                status = validate_request(&buffer.request, 0);
                if (status == IPC_SUCCESS &&
                    buffer.request.sender_role == ROLE_SENSOR)
                    sensor_scoid = info.scoid;

                reply_status(rcvid, buffer.request.sequence, status);
                break;

            case MSG_SENSOR_DATA:
                reply_status(rcvid, 0, IPC_ACCESS_DENIED);
                break;

            default:
                MsgError(rcvid, ENOSYS);
                break;
        }
    }

    name_detach(attach, 0);
    return EXIT_FAILURE;
}
