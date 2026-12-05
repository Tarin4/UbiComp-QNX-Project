#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <signal.h>
#include <time.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>

#include "../../../common/irrigation_ipc.h"

#define DEFAULT_HOST "192.168.56.1"
#define DEFAULT_PORT 5005
#define IPC_TIMEOUT_NS UINT64_C(3000000000)

static volatile sig_atomic_t running = 1;

static void stop_handler(int sig)
{
    (void)sig;
    running = 0;
}

static void json_value(char *out, size_t size,
                       int valid, int value)
{
    if (valid)
        snprintf(out, size, "%d", value);
    else
        snprintf(out, size, "null");
}

int main(void)
{
    const char *token = getenv("IRRIGATION_ANALYTICS_TOKEN");
    const char *host = getenv("IRRIGATION_UDP_HOST");
    const char *port_text = getenv("IRRIGATION_UDP_PORT");

    long port = DEFAULT_PORT;
    int coid = -1;
    uint32_t sequence = 0;

    setvbuf(stdout, NULL, _IOLBF, 0);

    if (!token || !token[0] ||
        strlen(token) >= AUTH_TOKEN_SIZE) {
        fprintf(stderr, "[ERROR] Invalid analytics token\n");
        return EXIT_FAILURE;
    }

    if (!host || !host[0])
        host = DEFAULT_HOST;

    if (port_text) {
        char *end;
        errno = 0;
        port = strtol(port_text, &end, 10);

        if (errno || end == port_text || *end ||
            port < 1 || port > 65535) {
            fprintf(stderr, "[ERROR] Invalid UDP port\n");
            return EXIT_FAILURE;
        }
    }

    signal(SIGINT, stop_handler);
    signal(SIGTERM, stop_handler);

    int sock = socket(AF_INET, SOCK_DGRAM, 0);

    if (sock == -1) {
        perror("[UDP] socket");
        return EXIT_FAILURE;
    }

    struct sockaddr_in destination;
    memset(&destination, 0, sizeof(destination));

    destination.sin_family = AF_INET;
    destination.sin_port = htons((uint16_t)port);

    if (inet_pton(AF_INET, host,
                  &destination.sin_addr) != 1) {
        fprintf(stderr, "[ERROR] Invalid destination IP\n");
        close(sock);
        return EXIT_FAILURE;
    }

    printf("[BRIDGE] Telemetry bridge started\n");
    printf("[UDP] Destination: %s:%ld\n", host, port);

    while (running) {

        if (coid == -1) {
            coid = name_open(BROKER_ATTACH_NAME, 0);

            if (coid == -1) {
                perror("[IPC] Connection failed");
                sleep(1);
                continue;
            }

            printf("[IPC] Connected to irrigation broker\n");
        }

        ipc_request_t request;
        telemetry_reply_t reply;

        memset(&request, 0, sizeof(request));
        memset(&reply, 0, sizeof(reply));

        request.type = MSG_GET_TELEMETRY;
        request.version = IPC_PROTOCOL_VERSION;
        request.sequence = ++sequence;
        request.sender_role = ROLE_ANALYTICS;

        memcpy(request.auth_token, token, strlen(token) + 1);

        request.checksum =
            IPC_CHECKSUM(request, ipc_request_t);

        reply.status = -1;

        uint64_t timeout = IPC_TIMEOUT_NS;

        if (TimerTimeout(
                CLOCK_MONOTONIC,
                _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                NULL, &timeout, NULL) == -1) {
            perror("[IPC] TimerTimeout");
            sleep(1);
            continue;
        }

        if (MsgSend(coid, &request, sizeof(request),
                    &reply, sizeof(reply)) == -1) {
            perror("[IPC] Telemetry request failed");
            name_close(coid);
            coid = -1;
            sleep(1);
            continue;
        }

        if (reply.sequence != request.sequence) {
            printf("[IPC] Invalid reply sequence\n");
            sleep(1);
            continue;
        }

        if (reply.status != IPC_SUCCESS &&
            reply.status != IPC_NO_DATA) {
            printf("[IPC] Request rejected: %d\n",
                   reply.status);
            sleep(1);
            continue;
        }

        int sensor_valid =
            reply.status == IPC_SUCCESS &&
            reply.sensor_valid == 1;

        int actuator_valid =
            reply.status == IPC_SUCCESS &&
            reply.actuator_valid == 1;

        char moisture[32], temperature[32];
        char humidity[32], water[32];
        char pump[32], emergency[32];

        json_value(moisture, sizeof(moisture),
                   sensor_valid, reply.soil_moisture);

        json_value(temperature, sizeof(temperature),
                   sensor_valid, reply.temperature);

        json_value(humidity, sizeof(humidity),
                   sensor_valid, reply.humidity);

        json_value(water, sizeof(water),
                   sensor_valid, reply.water_level);

        json_value(pump, sizeof(pump),
                   actuator_valid, reply.pump_status);

        json_value(emergency, sizeof(emergency),
                   actuator_valid, reply.emergency_status);

        char json[512];

        int length = snprintf(
            json, sizeof(json),
            "{"
            "\"sequence\":%lu,"
            "\"sensor_valid\":%s,"
            "\"actuator_valid\":%s,"
            "\"soil_moisture\":%s,"
            "\"temperature\":%s,"
            "\"humidity\":%s,"
            "\"water_level\":%s,"
            "\"pump_status\":%s,"
            "\"emergency_status\":%s"
            "}",
            (unsigned long)request.sequence,
            sensor_valid ? "true" : "false",
            actuator_valid ? "true" : "false",
            moisture, temperature,
            humidity, water,
            pump, emergency
        );

        if (length < 0 || length >= (int)sizeof(json)) {
            printf("[JSON] Serialization failed\n");
            sleep(1);
            continue;
        }

        ssize_t sent = sendto(
            sock,
            json,
            (size_t)length,
            0,
            (struct sockaddr *)&destination,
            sizeof(destination)
        );

        if (sent == -1) {
            perror("[UDP] Transmission failed");
        } else {
            printf("[UDP] Sent %ld bytes\n", (long)sent);
            printf("[JSON] %s\n", json);
        }

        sleep(1);
    }

    if (coid != -1)
        name_close(coid);

    close(sock);

    printf("[BRIDGE] Telemetry bridge stopped\n");

    return EXIT_SUCCESS;
}
