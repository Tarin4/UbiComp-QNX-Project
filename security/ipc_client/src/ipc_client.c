
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <sys/iofunc.h>
#include <sys/dispatch.h>
#include <sys/neutrino.h>

#define SERVER_NAME "irrigation_broker"
#define MSG_SENSOR_DATA 0x1001

typedef struct {
    uint16_t type;
    uint16_t reserved;
    int32_t soil_moisture;
} sensor_msg_t;

int main(void)
{
    int coid;
    sensor_msg_t message = {0};
    char reply[64] = {0};

    coid = name_open(SERVER_NAME, 0);

    if (coid == -1) {
        perror("name_open");
        return EXIT_FAILURE;
    }

    printf("[CLIENT] Connected to irrigation broker\n");

    message.type = MSG_SENSOR_DATA;
    message.soil_moisture = 25;

    printf("[CLIENT] Sending soil moisture: %d%%\n",
           (int)message.soil_moisture);

    if (MsgSend(coid, &message, sizeof(message),
                reply, sizeof(reply)) == -1) {
        perror("MsgSend");
        name_close(coid);
        return EXIT_FAILURE;
    }

    reply[sizeof(reply) - 1] = '\0';

    printf("[CLIENT] Server response: %s\n", reply);

    if (name_close(coid) == -1) {
        perror("name_close");
        return EXIT_FAILURE;
    }

    printf("[CLIENT] Connection closed\n");

    return strcmp(reply, "READING_RECEIVED") == 0
           ? EXIT_SUCCESS : EXIT_FAILURE;
}
