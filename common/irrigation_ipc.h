
#ifndef IRRIGATION_IPC_H
#define IRRIGATION_IPC_H

#include <stdint.h>
#include <sys/neutrino.h>

#define BROKER_ATTACH_NAME "irrigation_broker"
#define SERVER_NAME BROKER_ATTACH_NAME

#define IPC_PROTOCOL_VERSION 1
#define AUTH_TOKEN_SIZE 64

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

/* Pump states */
#define PUMP_OFF 0
#define PUMP_ON  1

/* Response codes */
#define IPC_SUCCESS           0
#define IPC_INVALID_TOKEN     1
#define IPC_INVALID_CHECKSUM  2
#define IPC_ACCESS_DENIED     3
#define IPC_INVALID_DATA      4
#define IPC_NO_DATA           5

/* Basic IPC test message */
typedef struct {
    uint16_t type;
    uint16_t reserved;
    int32_t soil_moisture;
} sensor_msg_t;

/* Extended sensor packet */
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

/* Broker response */
typedef struct {
    int32_t status;
    uint32_t sequence;
    char message[64];
} ipc_reply_t;

#endif
