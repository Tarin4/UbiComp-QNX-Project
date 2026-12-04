
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <sys/dispatch.h>
#include <sys/neutrino.h>
#include <sys/iomsg.h>

#include "../../../common/irrigation_ipc.h"

typedef union {
    struct _pulse pulse;
    uint16_t type;
    sensor_msg_t sensor;
} receive_buffer_t;

int main(void)
{
    name_attach_t *server;
    receive_buffer_t message;
    struct _msg_info info;
    rcvid_t rcvid;

    setvbuf(stdout, NULL, _IOLBF, 0);

    server = name_attach(NULL, SERVER_NAME, 0);

    if (server == NULL) {
        perror("name_attach");
        return EXIT_FAILURE;
    }

    printf("[IPC] Irrigation broker started\n");
    printf("[IPC] Server name: %s\n", SERVER_NAME);
    printf("[IPC] Server PID: %d\n", (int)getpid());
    printf("[IPC] Waiting for sensor messages...\n");

    while (1) {
        memset(&message, 0, sizeof(message));

        rcvid = MsgReceive(server->chid,
                           &message,
                           sizeof(message),
                           &info);

        if (rcvid == -1) {
            if (errno == EINTR)
                continue;

            perror("MsgReceive");
            break;
        }

        if (rcvid == 0) {
            if (message.pulse.code == _PULSE_CODE_DISCONNECT) {
                if (ConnectDetach(message.pulse.scoid) == -1)
                    perror("ConnectDetach");
                else
                    printf("[IPC] Client disconnected\n");
            }
            continue;
        }

        if (info.msglen < sizeof(message.type)) {
            MsgError(rcvid, EINVAL);
            continue;
        }

        if (message.type == _IO_CONNECT) {
            MsgReply(rcvid, EOK, NULL, 0);
            continue;
        }

        if (message.type != MSG_SENSOR_DATA) {
            MsgError(rcvid, ENOSYS);
            continue;
        }

        if (info.srcmsglen != sizeof(sensor_msg_t) ||
            info.msglen != sizeof(sensor_msg_t)) {
            MsgError(rcvid, EINVAL);
            continue;
        }

        if (message.sensor.soil_moisture < 0 ||
            message.sensor.soil_moisture > 100) {
            MsgError(rcvid, EINVAL);
            continue;
        }

        printf("[IPC] Soil moisture received: %d%%\n",
               (int)message.sensor.soil_moisture);

        const char reply[] = "READING_RECEIVED";

        if (MsgReply(rcvid, EOK, reply, sizeof(reply)) == -1)
            perror("MsgReply");
        else
            printf("[IPC] Reply sent successfully\n");
    }

    name_detach(server, 0);

    return EXIT_FAILURE;
}

