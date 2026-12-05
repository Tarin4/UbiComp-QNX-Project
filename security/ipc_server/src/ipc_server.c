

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
#define STALE_SECONDS 10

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
static struct timespec sensor_time;
static struct timespec actuator_time;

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
    const char *s = role_token(ROLE_SENSOR);
    const char *a = role_token(ROLE_ACTUATOR);
    const char *n = role_token(ROLE_ANALYTICS);

    if (!s || !a || !n)
        return 0;

    if (!s[0] || !a[0] || !n[0])
        return 0;

    if (strlen(s) >= AUTH_TOKEN_SIZE ||
        strlen(a) >= AUTH_TOKEN_SIZE ||
        strlen(n) >= AUTH_TOKEN_SIZE)
        return 0;

    if (strcmp(s, a) == 0 ||
        strcmp(s, n) == 0 ||
        strcmp(a, n) == 0)
        return 0;

    return 1;
}

static int token_valid(uint32_t role, const char *token)
{
    const char *expected = role_token(role);

    if (!expected)
        return 0;

    if (!memchr(token, '\0', AUTH_TOKEN_SIZE))
        return 0;

    return strcmp(expected, token) == 0;
}

static const char *status_text(int status)
{
    switch (status) {
        case IPC_SUCCESS:
            return "ACCEPTED";
        case IPC_INVALID_TOKEN:
            return "INVALID_TOKEN";
        case IPC_INVALID_CHECKSUM:
            return "INVALID_CHECKSUM";
        case IPC_ACCESS_DENIED:
            return "ACCESS_DENIED";
        case IPC_INVALID_DATA:
            return "INVALID_DATA";
        case IPC_NO_DATA:
            return "NO_DATA";
        case IPC_INVALID_VERSION:
            return "INVALID_VERSION";
        case IPC_EVENT_ERROR:
            return "EVENT_ERROR";
        default:
            return "UNKNOWN_ERROR";
    }
}

static int reply_status(rcvid_t rcvid,
                        uint32_t sequence,
                        int status)
{
    ipc_reply_t reply = {0};

    reply.status = status;
    reply.sequence = sequence;

    snprintf(reply.message, sizeof(reply.message),
             "%s", status_text(status));

    printf("[SECURITY] Sequence %u: %s\n",
           (unsigned int)sequence, reply.message);

    if (MsgReply(rcvid, EOK, &reply,
                 sizeof(reply)) == -1) {
        perror("MsgReply");
        return -1;
    }

    return 0;
}

static int validate_common(
    uint16_t version,
    uint32_t role,
    uint32_t required_role,
    const char *token,
    uint32_t received_crc,
    uint32_t calculated_crc)
{
    if (version != IPC_PROTOCOL_VERSION)
        return IPC_INVALID_VERSION;

    if (!role_token(role))
        return IPC_ACCESS_DENIED;

    if (required_role != 0 && role != required_role)
        return IPC_ACCESS_DENIED;

    if (!token_valid(role, token))
        return IPC_INVALID_TOKEN;

    if (received_crc != calculated_crc)
        return IPC_INVALID_CHECKSUM;

    return IPC_SUCCESS;
}

static int validate_sensor(const sensor_packet_t *p)
{
    int status = validate_common(
        p->version,
        p->sender_role,
        ROLE_SENSOR,
        p->auth_token,
        p->checksum,
        ipc_crc32(p, offsetof(sensor_packet_t, checksum))
    );

    if (status != IPC_SUCCESS)
        return status;

    if (p->soil_moisture < MOISTURE_MIN ||
        p->soil_moisture > MOISTURE_MAX ||
        p->humidity < HUMIDITY_MIN ||
        p->humidity > HUMIDITY_MAX ||
        p->water_level < WATER_LEVEL_MIN ||
        p->water_level > WATER_LEVEL_MAX ||
        p->temperature < -40 ||
        p->temperature > 85)
        return IPC_INVALID_DATA;

    return IPC_SUCCESS;
}

static int validate_actuator(const actuator_packet_t *p)
{
    int status = validate_common(
        p->version,
        p->sender_role,
        ROLE_ACTUATOR,
        p->auth_token,
        p->checksum,
        ipc_crc32(p, offsetof(actuator_packet_t, checksum))
    );

    if (status != IPC_SUCCESS)
        return status;

    if (p->pump_status != PUMP_OFF &&
        p->pump_status != PUMP_ON)
        return IPC_INVALID_DATA;

    if (p->emergency_status != EMERGENCY_NORMAL &&
        p->emergency_status != EMERGENCY_ACTIVE)
        return IPC_INVALID_DATA;

    if (p->emergency_status == EMERGENCY_ACTIVE &&
        p->pump_status == PUMP_ON)
        return IPC_INVALID_DATA;

    return IPC_SUCCESS;
}

static int validate_request(const ipc_request_t *p,
                            uint32_t required_role)
{
    return validate_common(
        p->version,
        p->sender_role,
        required_role,
        p->auth_token,
        p->checksum,
        ipc_crc32(p, offsetof(ipc_request_t, checksum))
    );
}

static int correct_length(const struct _msg_info *info,
                          size_t expected)
{
    return info->msglen == (int64_t)expected &&
           info->srcmsglen == (int64_t)expected;
}

static void remove_subscribers(int scoid)
{
    for (int i = 0; i < MAX_SUBSCRIBERS; i++) {
        if (subscribers[i].active &&
            subscribers[i].scoid == scoid) {

            memset(&subscribers[i], 0,
                   sizeof(subscribers[i]));
        }
    }
}

static int register_subscriber(
    rcvid_t rcvid,
    int scoid,
    const struct sigevent *event)
{
    int slot = -1;

    if (MsgVerifyEvent(rcvid, event) == -1)
        return IPC_EVENT_ERROR;

    for (int i = 0; i < MAX_SUBSCRIBERS; i++) {
        if (subscribers[i].active &&
            subscribers[i].scoid == scoid) {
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
    for (int i = 0; i < MAX_SUBSCRIBERS; i++) {
        if (!subscribers[i].active)
            continue;

        if (MsgDeliverEvent(
                subscribers[i].rcvid,
                &subscribers[i].event) == -1) {

            perror("[EVENT] Delivery failed");

            memset(&subscribers[i], 0,
                   sizeof(subscribers[i]));
        } else {
            printf("[EVENT] Notification delivered\n");
        }
    }
}

static int data_stale(const struct timespec *stamp)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now) == -1)
        return 1;

    double age =
        (double)(now.tv_sec - stamp->tv_sec) +
        (double)(now.tv_nsec - stamp->tv_nsec) / 1e9;

    return age > STALE_SECONDS;
}

static void store_sensor(const sensor_packet_t *p)
{
    telemetry.sensor_valid = 0;

    telemetry.soil_moisture = p->soil_moisture;
    telemetry.temperature = p->temperature;
    telemetry.humidity = p->humidity;
    telemetry.water_level = p->water_level;

    if (clock_gettime(CLOCK_MONOTONIC,
                      &sensor_time) == 0)
        telemetry.sensor_valid = 1;

    printf("[SENSOR] Moisture=%d%% Temperature=%dC "
           "Humidity=%d%% Water=%d%%\n",
           p->soil_moisture,
           p->temperature,
           p->humidity,
           p->water_level);
}

static void store_actuator(const actuator_packet_t *p)
{
    telemetry.actuator_valid = 0;

    telemetry.pump_status = p->pump_status;
    telemetry.emergency_status = p->emergency_status;

    if (clock_gettime(CLOCK_MONOTONIC,
                      &actuator_time) == 0)
        telemetry.actuator_valid = 1;

    printf("[ACTUATOR] Pump=%s Emergency=%s\n",
           p->pump_status == PUMP_ON ? "ON" : "OFF",
           p->emergency_status == EMERGENCY_ACTIVE ?
           "ACTIVE" : "NORMAL");
}

static void reply_telemetry(rcvid_t rcvid,
                            uint32_t sequence,
                            int status)
{
    telemetry_reply_t reply = {0};

    if (status == IPC_SUCCESS) {
        reply = telemetry;

        if (reply.sensor_valid &&
            data_stale(&sensor_time))
            reply.sensor_valid = 0;

        if (reply.actuator_valid &&
            data_stale(&actuator_time))
            reply.actuator_valid = 0;

        if (!reply.sensor_valid) {
            reply.soil_moisture = 0;
            reply.temperature = 0;
            reply.humidity = 0;
            reply.water_level = 0;
        }

        if (!reply.actuator_valid) {
            reply.pump_status = 0;
            reply.emergency_status = 0;
        }

        if (!reply.sensor_valid &&
            !reply.actuator_valid)
            status = IPC_NO_DATA;
    }

    reply.status = status;
    reply.sequence = sequence;

    if (MsgReply(rcvid, EOK,
                 &reply, sizeof(reply)) == -1)
        perror("MsgReply telemetry");

    printf("[TELEMETRY] %s\n", status_text(status));
}

int main(void)
{
    name_attach_t *attach;
    receive_buffer_t buffer;
    struct _msg_info info;
    rcvid_t rcvid;
    int status;

    setvbuf(stdout, NULL, _IOLBF, 0);

    if (!credentials_ready()) {
        fprintf(stderr,
                "[SECURITY] Missing or invalid role tokens\n");
        return EXIT_FAILURE;
    }

    if (ipc_crc32("123456789", 9) !=
        UINT32_C(0xCBF43926)) {

        fprintf(stderr, "[CRC32] Self-test FAILED\n");
        return EXIT_FAILURE;
    }

    printf("[CRC32] Self-test PASSED\n");

    attach = name_attach(NULL, BROKER_ATTACH_NAME, 0);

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
        memset(&buffer, 0, sizeof(buffer));
        memset(&info, 0, sizeof(info));

        rcvid = MsgReceive(
            attach->chid,
            &buffer,
            sizeof(buffer),
            &info
        );

        if (rcvid == -1) {
            if (errno == EINTR)
                continue;

            perror("MsgReceive");
            break;
        }

        if (rcvid == 0) {
            switch (buffer.pulse.code) {

                case _PULSE_CODE_DISCONNECT:
                    remove_subscribers(
                        buffer.pulse.scoid);

                    ConnectDetach(buffer.pulse.scoid);

                    printf("[IPC] Client disconnected\n");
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

                if (!correct_length(
                        &info, sizeof(sensor_packet_t))) {

                    reply_status(rcvid, 0,
                                 IPC_INVALID_DATA);
                    break;
                }

                status = validate_sensor(&buffer.sensor);

                if (status == IPC_SUCCESS)
                    store_sensor(&buffer.sensor);

                reply_status(
                    rcvid,
                    buffer.sensor.sequence,
                    status
                );

                if (status == IPC_SUCCESS)
                    notify_subscribers();

                break;

            case MSG_ACTUATOR_STATUS:

                if (!correct_length(
                        &info, sizeof(actuator_packet_t))) {

                    reply_status(rcvid, 0,
                                 IPC_INVALID_DATA);
                    break;
                }

                status = validate_actuator(
                    &buffer.actuator);

                if (status == IPC_SUCCESS)
                    store_actuator(&buffer.actuator);

                reply_status(
                    rcvid,
                    buffer.actuator.sequence,
                    status
                );

                if (status == IPC_SUCCESS)
                    notify_subscribers();

                break;

            case MSG_GET_TELEMETRY:

                if (!correct_length(
                        &info, sizeof(ipc_request_t))) {

                    reply_telemetry(
                        rcvid, 0, IPC_INVALID_DATA);
                    break;
                }

                status = validate_request(
                    &buffer.request,
                    ROLE_ANALYTICS
                );

                reply_telemetry(
                    rcvid,
                    buffer.request.sequence,
                    status
                );

                break;

            case MSG_REGISTER_EVENT:

                if (!correct_length(
                        &info, sizeof(ipc_event_request_t))) {

                    reply_status(rcvid, 0,
                                 IPC_INVALID_DATA);
                    break;
                }

                status = validate_request(
                    &buffer.event_request.request,
                    ROLE_ANALYTICS
                );

                if (status == IPC_SUCCESS) {
                    status = register_subscriber(
                        rcvid,
                        info.scoid,
                        &buffer.event_request.event
                    );
                }

                if (reply_status(
                        rcvid,
                        buffer.event_request.request.sequence,
                        status) == -1 &&
                    status == IPC_SUCCESS) {

                    remove_subscribers(info.scoid);
                }

                break;

            case MSG_HEARTBEAT:

                if (!correct_length(
                        &info, sizeof(ipc_request_t))) {

                    reply_status(rcvid, 0,
                                 IPC_INVALID_DATA);
                    break;
                }

                status = validate_request(
                    &buffer.request, 0);

                reply_status(
                    rcvid,
                    buffer.request.sequence,
                    status
                );

                break;

            case MSG_SENSOR_DATA:

                reply_status(
                    rcvid, 0, IPC_ACCESS_DENIED);

                break;

            default:

                MsgError(rcvid, ENOSYS);
                break;
        }
    }

    name_detach(attach, 0);

    return EXIT_FAILURE;
}
