#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <time.h>
#include <signal.h>
#include <pthread.h>
#include <stdatomic.h>
#include <errno.h>
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#if __has_include("../../common/irrigation_ipc.h")
#include "../../common/irrigation_ipc.h"
#else
#include "../common/irrigation_ipc.h"
#endif

#define BUFFER_SIZE 10
#define PERIOD_SEC 1
#define DEADLINE_MS 1000.0
#define ANOMALY_CHANCE 20

typedef struct { int soil_moisture, temperature, humidity, water_level; } SensorData;
static SensorData buffer[BUFFER_SIZE];
static unsigned head, count, accepted, rejected, overwritten;
static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static atomic_int stopping;
static double max_ms;
static unsigned misses;
static int moisture = 75;
static int coid = -1;
static const char *token;
static uint32_t sequence, sensor_tick;

static double elapsed(struct timespec a, struct timespec b) {
    return (b.tv_sec-a.tv_sec)*1000.0+(b.tv_nsec-a.tv_nsec)/1000000.0;
}
static SensorData generate(void) {
    static unsigned scenario_tick = 0;

    if (getenv("IRRIGATION_TEST_SCENARIOS")) {
        unsigned phase = (scenario_tick++ / 8) % 4;

        switch (phase) {
            case 0:
                puts("[SCENARIO] Normal moisture");
                return (SensorData){75, 28, 60, 80};
            case 1:
                puts("[SCENARIO] Dry soil");
                return (SensorData){20, 30, 55, 80};
            case 2:
                puts("[SCENARIO] Low water");
                return (SensorData){20, 30, 55, 5};
            default:
                puts("[SCENARIO] Moisture recovered");
                return (SensorData){80, 28, 60, 80};
        }
    }
    /* Simulated drying and periodic refill, not actual pump feedback. */
    moisture -= 1 + rand()%2;
    if (moisture < 25) moisture = 75;
    SensorData d = {moisture, 25+rand()%16, 40+rand()%51, 30+rand()%71};
    if (rand()%100 < ANOMALY_CHANCE) {
        switch(rand()%4) {
            case 0: d.soil_moisture=150; break;
            case 1: d.temperature=120; break;
            case 2: d.humidity=-20; break;
            case 3: d.water_level=130; break;
        }
    }
    return d;
}
static int valid(SensorData d) {
    return d.soil_moisture>=MOISTURE_MIN && d.soil_moisture<=MOISTURE_MAX &&
           d.temperature>=-10 && d.temperature<=60 &&
           d.humidity>=HUMIDITY_MIN && d.humidity<=HUMIDITY_MAX &&
           d.water_level>=WATER_LEVEL_MIN && d.water_level<=WATER_LEVEL_MAX;
}
static void notify_anomaly(void) {
    if (!token) return;

    if (coid < 0)
        coid = name_open(BROKER_ATTACH_NAME, 0);

    if (coid < 0) {
        perror("[PULSE] name_open");
        return;
    }

    ipc_request_t req = {0};
    ipc_reply_t reply = {0};

    req.type = MSG_HEARTBEAT;
    req.version = IPC_PROTOCOL_VERSION;
    req.sequence = ++sequence;
    req.sender_role = ROLE_SENSOR;

    snprintf(req.auth_token,
             sizeof req.auth_token, "%s", token);

    req.checksum = IPC_CHECKSUM(req, ipc_request_t);

    uint64_t timeout = 200000000ULL;

    if (TimerTimeout(CLOCK_MONOTONIC,
                     _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                     NULL, &timeout, NULL) == -1)
        return;

    if (MsgSend(coid, &req, sizeof req,
                &reply, sizeof reply) == -1) {
        perror("[HEARTBEAT]");
        name_close(coid);
        coid = -1;
        return;
    }

    if (reply.status != IPC_SUCCESS ||
        reply.sequence != req.sequence) {
        puts("[HEARTBEAT] Authentication rejected");
        return;
    }

    if (MsgSendPulse(coid, -1,
                     PULSE_SENSOR_ANOMALY,
                     (int)sensor_tick) == -1) {
        perror("[PULSE] anomaly notification failed");
    } else {
        puts("[PULSE] Sensor anomaly notification sent");
    }
}

static void publish(SensorData d) {
    if (!token) return;
    if (coid<0) coid=name_open(BROKER_ATTACH_NAME,0);
    if (coid<0) { perror("name_open"); return; }
    sensor_packet_t p={0}; ipc_reply_t reply={0};
    p.type=MSG_SECURE_SENSOR; p.version=IPC_PROTOCOL_VERSION;
    p.sequence=++sequence; p.sender_role=ROLE_SENSOR;
    p.soil_moisture=d.soil_moisture; p.temperature=d.temperature;
    p.humidity=d.humidity; p.water_level=d.water_level;
    snprintf(p.auth_token,sizeof p.auth_token,"%s",token);
    p.checksum=IPC_CHECKSUM(p,sensor_packet_t);
    uint64_t timeout=200000000ULL;
    if (TimerTimeout(CLOCK_MONOTONIC,_NTO_TIMEOUT_SEND|_NTO_TIMEOUT_REPLY,NULL,&timeout,NULL)==-1) {
        perror("TimerTimeout"); return;
    }
    if (MsgSend(coid,&p,sizeof p,&reply,sizeof reply)==-1) {
        perror("MsgSend"); name_close(coid); coid=-1;
    } else printf("[IPC] sequence=%u status=%d\n",p.sequence,reply.status);
}
static void *monitor(void *arg) {
    (void)arg;
    while (!atomic_load(&stopping)) {
        struct timespec delay={2,0}; nanosleep(&delay,NULL);
        pthread_mutex_lock(&lock);
        unsigned n=count,a=accepted,r=rejected,o=overwritten,h=head,m=misses;
        double sum=0,w=max_ms;
        for(unsigned i=0;i<n;i++) sum+=buffer[i].soil_moisture;
        pthread_mutex_unlock(&lock);
        printf("[MONITOR] accepted=%u rejected=%u buffer=%u/%d next=%u overwritten=%u average=%.2f max_observed_ms=%.3f deadline_misses=%u\n",a,r,n,BUFFER_SIZE,h,o,n?sum/n:0,w,m);
    }
    return NULL;
}
/* Isolated lost-update experiment: atomic loads/stores avoid undefined C data races.
   The barrier deliberately forces both workers to read the same old value. */
static atomic_uint experiment_counter;
static pthread_barrier_t barrier;
static pthread_mutex_t experiment_lock=PTHREAD_MUTEX_INITIALIZER;
static void *experiment(void *arg) {
    int safe=*(int*)arg;
    for(unsigned i=0;i<1000;i++) {
        if(safe) pthread_mutex_lock(&experiment_lock);
        unsigned old=atomic_load(&experiment_counter);
        if(!safe) pthread_barrier_wait(&barrier);
        atomic_store(&experiment_counter,old+1);
        if(safe) pthread_mutex_unlock(&experiment_lock);
        else pthread_barrier_wait(&barrier);
    }
    return NULL;
}
static int race_test(void) {
    for(int safe=0;safe<=1;safe++) {
        pthread_t a,b; atomic_store(&experiment_counter,0);
        if(pthread_barrier_init(&barrier,NULL,2)) return 1;
        if(pthread_create(&a,NULL,experiment,&safe) || pthread_create(&b,NULL,experiment,&safe)) return 1;
        pthread_join(a,NULL); pthread_join(b,NULL); pthread_barrier_destroy(&barrier);
        printf("[%s] expected=2000 actual=%u\n",safe?"MUTEX":"LOST UPDATE",atomic_load(&experiment_counter));
    }
    return 0;
}
int main(int argc,char **argv) {
    if(argc>1 && !strcmp(argv[1],"--race-test")) return race_test();
    token=getenv("IRRIGATION_SENSOR_TOKEN");
    if(token && (!*token || strlen(token)>=AUTH_TOKEN_SIZE)) { fprintf(stderr,"Invalid token length\n"); return 1; }
    srand((unsigned)time(NULL));
    sigset_t signals; sigemptyset(&signals); sigaddset(&signals,SIGUSR1); sigaddset(&signals,SIGINT); sigaddset(&signals,SIGTERM);
    if(pthread_sigmask(SIG_BLOCK,&signals,NULL)) return 1;
    timer_t timer; struct sigevent event={0}; struct itimerspec spec={0};
    event.sigev_notify=SIGEV_SIGNAL; event.sigev_signo=SIGUSR1;
    if(timer_create(CLOCK_MONOTONIC,&event,&timer)==-1) { perror("timer_create"); return 1; }
    spec.it_value.tv_sec=PERIOD_SEC; spec.it_interval.tv_sec=PERIOD_SEC;
    if(timer_settime(timer,0,&spec,NULL)==-1) { perror("timer_settime"); timer_delete(timer); return 1; }
    pthread_t worker;
    if(pthread_create(&worker,NULL,monitor,NULL)) { timer_delete(timer); return 1; }
    printf("SensorNode started | %s | period=%ds | deadline=%.0fms\n",token?"IPC enabled":"standalone",PERIOD_SEC,DEADLINE_MS);
    struct timespec release; clock_gettime(CLOCK_MONOTONIC,&release); release.tv_sec+=PERIOD_SEC;
    for(;;) {
        int sig; if(sigwait(&signals,&sig)) break;
        if(sig!=SIGUSR1) break;
        int overrun=timer_getoverrun(timer); if(overrun<0) overrun=0;
        sensor_tick++; SensorData d=generate(); int ok=valid(d);
        pthread_mutex_lock(&lock);
        if(ok) { accepted++; if(count==BUFFER_SIZE) overwritten++; else count++; buffer[head]=d; head=(head+1)%BUFFER_SIZE; }
        else rejected++;
        pthread_mutex_unlock(&lock);
        printf("[%s] moisture=%d%% temp=%dC humidity=%d%% water=%d%%\n",ok?"VALID":"ANOMALY",d.soil_moisture,d.temperature,d.humidity,d.water_level);
        if(ok) publish(d); else notify_anomaly();
        struct timespec end; clock_gettime(CLOCK_MONOTONIC,&end);
        double ms=elapsed(release,end);
        pthread_mutex_lock(&lock);
        if(ms>max_ms) max_ms=ms;
        misses+=(unsigned)overrun+(ms>DEADLINE_MS*(overrun+1));
        pthread_mutex_unlock(&lock);
        release.tv_sec+=(overrun+1)*PERIOD_SEC;
        fflush(stdout);
    }
    timer_delete(timer); atomic_store(&stopping,1); pthread_join(worker,NULL);
    if(coid>=0) name_close(coid);
    return 0;
}
