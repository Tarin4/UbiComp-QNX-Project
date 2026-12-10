#define _POSIX_C_SOURCE 200809L
#define _QNX_SOURCE
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <time.h>
#include <signal.h>
#include <errno.h>
#ifdef __QNXNTO__
#include <sys/neutrino.h>
#include <sys/dispatch.h>
#include "../../common/irrigation_ipc.h"
#endif
#define WINDOW 10
#define PERIOD_SEC 1
#define HORIZON 5
#define DRY_THRESHOLD 30.0
#define DEADLINE_MS 1000.0

typedef struct { int moisture, temperature, humidity, water, pump, emergency, actuator_valid; uint64_t sequence, sample_ns; } Reading;
typedef struct { double t, y; } Point;
static Point history[WINDOW];
static unsigned count, head, accepted, skipped, misses;
static double max_ms, error_sum;
static unsigned error_count;
static volatile sig_atomic_t running=1;
static void stop(int sig){(void)sig;running=0;}
static double seconds(struct timespec t){return t.tv_sec+t.tv_nsec/1e9;}
static double clamp(double x){return x<0?0:x>100?100:x;}
static double absolute(double x){return x<0?-x:x;}
static void insert(double t,double y){history[head]=(Point){t,y};head=(head+1)%WINDOW;if(count<WINDOW)count++;}
static Point point(unsigned i){return history[(head+WINDOW-count+i)%WINDOW];}
static int valid(Reading r){return r.moisture>=0&&r.moisture<=100&&r.temperature>=-10&&r.temperature<=60&&r.humidity>=0&&r.humidity<=100&&r.water>=0&&r.water<=100;}
static int predict(double now,double *avg,double *slope,double *future){
 double sx=0,sy=0,sxx=0,sxy=0;double base=point(0).t;
 for(unsigned i=0;i<count;i++){Point p=point(i);double x=p.t-base;sx+=x;sy+=p.y;sxx+=x*x;sxy+=x*p.y;}
 *avg=sy/count;double den=count*sxx-sx*sx;
 if(count<3||den<=1e-9)return 0;
 *slope=(count*sxy-sx*sy)/den;
 *future=clamp((sy-*slope*sx)/count+*slope*(now-base+HORIZON));return 1;
}
#ifdef __QNXNTO__
static int coid=-1;
static uint32_t request_sequence;
static uint64_t last_sample_id;
static uint64_t last_sample_ns;
static unsigned duplicates;
static int fetch(const char *token,Reading *r){
 if(coid<0)coid=name_open(BROKER_ATTACH_NAME,0);
 if(coid<0){perror("name_open");return 0;}
 ipc_request_t req={0};telemetry_reply_t reply={0};
 req.type=MSG_GET_TELEMETRY;req.version=IPC_PROTOCOL_VERSION;req.sequence=++request_sequence;req.sender_role=ROLE_ANALYTICS;
 snprintf(req.auth_token,sizeof req.auth_token,"%s",token);req.checksum=IPC_CHECKSUM(req,ipc_request_t);
 uint64_t timeout=200000000ULL;
 if(TimerTimeout(CLOCK_MONOTONIC,_NTO_TIMEOUT_SEND|_NTO_TIMEOUT_REPLY,NULL,&timeout,NULL)==-1){perror("TimerTimeout");return 0;}
 if(MsgSend(coid,&req,sizeof req,&reply,sizeof reply)==-1){perror("MsgSend");name_close(coid);coid=-1;return 0;}
 if(reply.status!=IPC_SUCCESS||!reply.sensor_valid){printf("[IPC] No valid telemetry; status=%d\n",reply.status);return 0;}
 *r=(Reading){reply.soil_moisture,reply.temperature,reply.humidity,reply.water_level,reply.pump_status,reply.emergency_status,reply.actuator_valid,reply.sensor_sample_id,
reply.sensor_sample_ns};

 if(reply.sequence != req.sequence)
     return 0;

 struct timespec now;
 if(clock_gettime(CLOCK_MONOTONIC,&now)==-1)
     return 0;

 uint64_t now_ns =
     (uint64_t)now.tv_sec * UINT64_C(1000000000)
     + (uint64_t)now.tv_nsec;

 if(!r->sequence || !r->sample_ns ||
    now_ns < r->sample_ns ||
    now_ns-r->sample_ns >
        UINT64_C(1000000)*SENSOR_STALE_MS) {
     puts("[FRESHNESS] Stale sensor sample rejected");
     return 0;
 }

 if(r->sequence == last_sample_id &&
    r->sample_ns == last_sample_ns) {
     printf("[DUPLICATE] sample=%llu skipped=%u\n",
            (unsigned long long)r->sequence,
            ++duplicates);

     printf("[ACTUATOR] Pump=%s Emergency=%s\n",
            r->actuator_valid ?
                (r->pump ? "ON" : "OFF") : "UNKNOWN",
            r->actuator_valid ?
                (r->emergency ? "ACTIVE" : "NORMAL") :
                "UNKNOWN");

     return 0;
 }

 last_sample_id = r->sequence;
 last_sample_ns = r->sample_ns;

 printf("[FRESH] sample=%llu age_ms=%.2f\n",
        (unsigned long long)r->sequence,
        (now_ns-r->sample_ns)/1000000.0);

 return 1;
}
#endif
static Reading simulate(void){static int moisture=77;static uint32_t seq;moisture-=1+rand()%2;if(moisture<25)moisture=75;return (Reading){moisture,25+rand()%16,40+rand()%51,30+rand()%71,0,0,0,++seq};}
static void dashboard(Reading r,double now,int live){
 static double previous_prediction, prediction_time;static int pending;
 if(count&&r.moisture-point(count-1).y>20){count=head=0;pending=0;puts("[ANALYTICS] Moisture jump; trend window reset");}
 if(pending&&now>=prediction_time){if(now-prediction_time<=1.5){error_sum+=absolute(r.moisture-previous_prediction);error_count++;}pending=0;}
 insert(now,r.moisture);accepted++;
 double avg=0,slope=0,future=0;int ready=predict(now,&avg,&slope,&future);
 printf("\n=== IRRIGATION ANALYTICS | %s ===\n",live?"BROKER":"SIMULATION");
 printf("Sample: %u | Window: %u/%d\nMoisture: %d%% | Temperature: %d C | Humidity: %d%% | Water: %d%%\n",accepted,count,WINDOW,r.moisture,r.temperature,r.humidity,r.water);
 printf("Pump: %s | Emergency: %s\n",r.actuator_valid?(r.pump?"ON":"OFF"):"UNKNOWN",r.actuator_valid?(r.emergency?"ACTIVE":"NORMAL"):"UNKNOWN");
 printf("Moving average: %.2f%%\n",avg);
 if(ready){printf("Trend: %.3f percentage points/sec\nPredicted moisture (+%d sec): %.2f%%\n",slope,HORIZON,future);if(!pending){previous_prediction=future;prediction_time=now+HORIZON;pending=1;}}
 else puts("Prediction: collecting samples");
 printf("Recommendation: %s\n",r.actuator_valid&&r.emergency?"Emergency active - refer to actuator safety controller":r.water<=10?"Check water supply":r.moisture<=DRY_THRESHOLD?"Irrigation needed":ready&&future<=DRY_THRESHOLD?"Prepare irrigation":"Monitor");
 if(error_count)printf("Observed prediction MAE: %.2f percentage points (%u comparisons)\n",error_sum/error_count,error_count);
}
static pthread_mutex_t worker_lock =
    PTHREAD_MUTEX_INITIALIZER;

static pthread_cond_t worker_cond =
    PTHREAD_COND_INITIALIZER;

static Reading worker_reading;
static double worker_time;
static int worker_live;
static int worker_pending;
static int worker_stop;

static void *analytics_worker(void *arg) {
    (void)arg;

    int policy;
    struct sched_param sp;

    if (pthread_getschedparam(pthread_self(),
                              &policy, &sp) == 0) {
        int minimum = sched_get_priority_min(policy);

        if (sp.sched_priority > minimum) {
            sp.sched_priority--;

            int rc = pthread_setschedparam(
                pthread_self(), policy, &sp);

            if (rc != 0)
                printf("[THREAD] Priority error: %d\n", rc);
        }

        if (pthread_getschedparam(pthread_self(),
                                  &policy, &sp) == 0)
            printf("[THREAD] Analytics worker priority=%d\n",
                   sp.sched_priority);
    }

    pthread_mutex_lock(&worker_lock);

    while (!worker_stop) {
        while (!worker_pending && !worker_stop)
            pthread_cond_wait(&worker_cond, &worker_lock);

        if (worker_stop)
            break;

        Reading r = worker_reading;
        double t = worker_time;
        int live = worker_live;

        pthread_mutex_unlock(&worker_lock);

        dashboard(r, t, live);

        pthread_mutex_lock(&worker_lock);
        worker_pending = 0;
        pthread_cond_broadcast(&worker_cond);
    }

    pthread_mutex_unlock(&worker_lock);
    return NULL;
}

static void submit_reading(Reading r, double t, int live) {
    pthread_mutex_lock(&worker_lock);

    worker_reading = r;
    worker_time = t;
    worker_live = live;
    worker_pending = 1;

    pthread_cond_broadcast(&worker_cond);

    while (worker_pending)
        pthread_cond_wait(&worker_cond, &worker_lock);

    pthread_mutex_unlock(&worker_lock);
}

#ifdef __QNXNTO__

static atomic_int event_stop;

static void *event_listener(void *arg) {
    const char *token = arg;

    int chid = ChannelCreate(0);
    if (chid == -1) {
        perror("[EVENT] ChannelCreate");
        return NULL;
    }

    int pulse_coid = ConnectAttach(
        0, 0, chid, _NTO_SIDE_CHANNEL, 0);

    int broker = name_open(BROKER_ATTACH_NAME, 0);

    if (pulse_coid == -1 || broker == -1) {
        perror("[EVENT] Connection");
        goto cleanup;
    }

    ipc_event_request_t req = {0};
    ipc_reply_t reply = {0};

    req.request.type = MSG_REGISTER_EVENT;
    req.request.version = IPC_PROTOCOL_VERSION;
    req.request.sequence = 1;
    req.request.sender_role = ROLE_ANALYTICS;

    snprintf(req.request.auth_token,
             sizeof req.request.auth_token,
             "%s", token);

    req.request.checksum =
        IPC_CHECKSUM(req.request, ipc_request_t);

    SIGEV_PULSE_INIT(&req.event, pulse_coid,
                     SIGEV_PULSE_PRIO_INHERIT,
                     PULSE_TELEMETRY_READY, 0);

    if (MsgRegisterEvent(&req.event, broker) == -1) {
        perror("[EVENT] MsgRegisterEvent");
        goto cleanup;
    }

    uint64_t timeout = 1000000000ULL;

    if (TimerTimeout(CLOCK_MONOTONIC,
                     _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                     NULL, &timeout, NULL) == -1) {
        perror("[EVENT] TimerTimeout");
        goto cleanup;
    }

    if (MsgSend(broker, &req, sizeof req,
                &reply, sizeof reply) == -1) {
        perror("[EVENT] Registration");
        goto cleanup;
    }

    if (reply.status != IPC_SUCCESS) {
        printf("[EVENT] Registration rejected: %d\n",
               reply.status);
        goto cleanup;
    }

    puts("[EVENT] Subscription registered successfully");

    while (!atomic_load(&event_stop)) {
        struct _pulse pulse;
        uint64_t wait_ns = 1000000000ULL;

        if (TimerTimeout(CLOCK_MONOTONIC,
                         _NTO_TIMEOUT_RECEIVE,
                         NULL, &wait_ns, NULL) == -1) {
            perror("[EVENT] Receive timeout setup");
            break;
        }

        int rc = MsgReceivePulse(
            chid, &pulse, sizeof pulse, NULL);

        if (rc == -1) {
            if (errno == ETIMEDOUT || errno == EINTR)
                continue;

            perror("[EVENT] Receive");
            break;
        }

        if (pulse.code == PULSE_TELEMETRY_READY)
            puts("[EVENT] Telemetry-ready pulse received");
    }

cleanup:
    if (broker >= 0)
        name_close(broker);

    if (pulse_coid >= 0)
        ConnectDetach(pulse_coid);

    ChannelDestroy(chid);
    return NULL;
}

#endif

int main(int argc,char **argv){
 int live=argc>1&&!strcmp(argv[1],"--ipc");
 if(argc>1&&!live&&strcmp(argv[1],"--simulate")){fprintf(stderr,"Usage: %s [--simulate|--ipc]\n",argv[0]);return EXIT_FAILURE;}
 const char *token=getenv("IRRIGATION_ANALYTICS_TOKEN");
#ifdef __QNXNTO__
 if(live&&(!token||!*token||strlen(token)>=AUTH_TOKEN_SIZE)){fputs("Set a valid IRRIGATION_ANALYTICS_TOKEN first.\n",stderr);return EXIT_FAILURE;}
#else
 (void)token;if(live){fputs("IPC requires QNX.\n",stderr);return EXIT_FAILURE;}
#endif
 struct sigaction sa={0};sa.sa_handler=stop;sigemptyset(&sa.sa_mask);sigaction(SIGINT,&sa,NULL);sigaction(SIGTERM,&sa,NULL);
 srand((unsigned)time(NULL));struct timespec release,start,end;
 if(clock_gettime(CLOCK_MONOTONIC,&release)==-1)return EXIT_FAILURE;
 puts("AnalyticsNode started; advisory only, no actuator commands.");

 pthread_t worker;
 int main_policy;
 struct sched_param main_sp;

 if (pthread_getschedparam(pthread_self(),
                           &main_policy, &main_sp) == 0)
     printf("[THREAD] Main priority=%d\n",
            main_sp.sched_priority);

 if (pthread_create(&worker, NULL,
                    analytics_worker, NULL) != 0) {
     fputs("Worker creation failed\n", stderr);
     return EXIT_FAILURE;
 }

#ifdef __QNXNTO__
 pthread_t listener;
 int listener_started = 0;

 if (live) {
     listener_started =
         pthread_create(&listener, NULL,
                        event_listener, (void *)token) == 0;

     if (!listener_started)
         puts("[EVENT] Listener creation failed");
 }
#endif
 while(running){
 clock_gettime(CLOCK_MONOTONIC,&start);Reading r={0};int ok=0;
#ifdef __QNXNTO__
 if(live)ok=fetch(token,&r);else
#endif
 {r=simulate();ok=1;}
 if(ok&&valid(r))submit_reading(r,live ? r.sample_ns/1e9 : seconds(start),live);else{skipped++;puts("[ANALYTICS] Missing or invalid sample; prediction not updated");}
 clock_gettime(CLOCK_MONOTONIC,&end);double ms=(seconds(end)-seconds(release))*1000;if(ms>max_ms)max_ms=ms;if(ms>DEADLINE_MS)misses++;
 printf("[TIMING] response_ms=%.3f max_observed_ms=%.3f deadline_misses=%u skipped=%u\n",ms,max_ms,misses,skipped);fflush(stdout);
 release.tv_sec+=PERIOD_SEC;
 while(seconds(release)<seconds(end)){release.tv_sec+=PERIOD_SEC;misses++;}
 int rc;do{rc=clock_nanosleep(CLOCK_MONOTONIC,TIMER_ABSTIME,&release,NULL);}while(rc==EINTR&&running);
 if(rc&&rc!=EINTR){fprintf(stderr,"clock_nanosleep: %d\n",rc);break;}
 }
 pthread_mutex_lock(&worker_lock);
 worker_stop = 1;
 pthread_cond_broadcast(&worker_cond);
 pthread_mutex_unlock(&worker_lock);
 pthread_join(worker, NULL);

#ifdef __QNXNTO__
 atomic_store(&event_stop, 1);

 if (listener_started)
     pthread_join(listener, NULL);

 if(coid>=0)name_close(coid);
#endif
 return EXIT_SUCCESS;
}
