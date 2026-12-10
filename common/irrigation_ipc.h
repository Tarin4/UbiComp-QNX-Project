
#ifndef IRRIGATION_IPC_H
#define IRRIGATION_IPC_H

#include <stdint.h>
#include <stddef.h>
#include <signal.h>
#include <sys/neutrino.h>

#define BROKER_ATTACH_NAME "irrigation_broker"
#define SERVER_NAME BROKER_ATTACH_NAME

#define IPC_PROTOCOL_VERSION 2
#define AUTH_TOKEN_SIZE 64
#define SENSOR_STALE_MS 2500

/* Message types */
#define MSG_SENSOR_DATA       0x1001
#define MSG_ACTUATOR_STATUS   0x1002
#define MSG_GET_TELEMETRY     0x1003
#define MSG_REGISTER_EVENT    0x1004
#define MSG_HEARTBEAT         0x1005
#define MSG_SECURE_SENSOR     0x1006

/* Sender roles */
#define ROLE_SENSOR           1
#define ROLE_ACTUATOR         2
#define ROLE_ANALYTICS        3

/* Application pulse codes */
#define PULSE_SENSOR_ANOMALY  (_PULSE_CODE_MINAVAIL + 1)
#define PULSE_EMERGENCY       (_PULSE_CODE_MINAVAIL + 2)
#define PULSE_TELEMETRY_READY (_PULSE_CODE_MINAVAIL + 3)

/* Pump and emergency states */
#define PUMP_OFF              0
#define PUMP_ON               1
#define EMERGENCY_NORMAL      0
#define EMERGENCY_ACTIVE      1

/* Response codes */
#define IPC_SUCCESS           0
#define IPC_INVALID_TOKEN     1
#define IPC_INVALID_CHECKSUM  2
#define IPC_ACCESS_DENIED     3
#define IPC_INVALID_DATA      4
#define IPC_NO_DATA           5
#define IPC_INVALID_VERSION   6
#define IPC_EVENT_ERROR       7

/* Sensor measurement limits */
#define MOISTURE_MIN          0
#define MOISTURE_MAX          100
#define HUMIDITY_MIN          0
#define HUMIDITY_MAX          100
#define WATER_LEVEL_MIN       0
#define WATER_LEVEL_MAX       100

/* Basic IPC test message */
typedef struct {
    uint16_t type;
    uint16_t reserved;
    int32_t soil_moisture;
} sensor_msg_t;

/* Authenticated sensor packet */
typedef struct {
    uint16_t type;
    uint16_t version;
    uint32_t sequence;
    uint32_t sender_role;

    int32_t soil_moisture;
    int32_t temperature;
    int32_t humidity;
    int32_t water_level;

    char auth_token[AUTH_TOKEN_SIZE];
    uint32_t checksum;
} sensor_packet_t;

/* Actuator status packet */
typedef struct {
    uint16_t type;
    uint16_t version;
    uint32_t sequence;
    uint32_t sender_role;

    int32_t pump_status;
    int32_t emergency_status;

    char auth_token[AUTH_TOKEN_SIZE];
    uint32_t checksum;
} actuator_packet_t;

/* Authenticated request */
typedef struct {
    uint16_t type;
    uint16_t version;
    uint32_t sequence;
    uint32_t sender_role;

    char auth_token[AUTH_TOKEN_SIZE];
    uint32_t checksum;
} ipc_request_t;

/* Secure event registration */
typedef struct {
    ipc_request_t request;
    struct sigevent event;
} ipc_event_request_t;

/* Standard broker response */
typedef struct {
    int32_t status;
    uint32_t sequence;
    char message[64];
} ipc_reply_t;

/* Aggregated telemetry response */
typedef struct {
    int32_t status;
    uint32_t sequence; /* Echoed telemetry request sequence. */

    int32_t sensor_valid;
    int32_t actuator_valid;

    uint64_t sensor_sample_id; /* Assigned by the broker. */
    uint64_t sensor_sample_ns; /* Broker receipt time on CLOCK_MONOTONIC. */

    int32_t soil_moisture;
    int32_t temperature;
    int32_t humidity;
    int32_t water_level;
    int32_t pump_status;
    int32_t emergency_status;
} telemetry_reply_t;

/* CRC32: ISO-HDLC */
static inline uint32_t ipc_crc32(const void *data, size_t length)
{
    const uint8_t *bytes = (const uint8_t *)data;
    uint32_t crc = UINT32_C(0xFFFFFFFF);

    for (size_t i = 0; i < length; i++) {
        crc ^= bytes[i];

        for (int bit = 0; bit < 8; bit++) {
            if (crc & 1U)
                crc = (crc >> 1) ^ UINT32_C(0xEDB88320);
            else
                crc >>= 1;
        }
    }

    return crc ^ UINT32_C(0xFFFFFFFF);
}

#define IPC_CHECKSUM(packet, packet_type) \
    ipc_crc32(&(packet), offsetof(packet_type, checksum))

#endif