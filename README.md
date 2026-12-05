# UbiComp QNX Project

SCSE 3143 — Real-Time IoT-Based Smart Irrigation and Safety Monitoring System Using QNX Neutrino RTOS.

## Branch responsibilities

| Branch | Member | Responsibilities |
| --- | --- | --- |
| `main` | All members | Integration and final testing |
| `tarin` | Tarin | Native QNX IPC, authentication, integrity, access protection, events, disconnect handling and telemetry |
| `fatima` | Fatima | Actuator, safety, watchdog, scheduling, priority inheritance, WCET, fault/stress testing and host GenAI |
| `abedel-rahman` | Abdel Rahman | Sensors, timers, filtering, ring buffer, mutexes, analytics, prediction and dashboard |

## Project structure

| Folder | Description |
| --- | --- |
| `sensors/` | Sensor simulation and filtering |
| `actuator/` | Actuator control and watchdog |
| `security/` | IPC and security |
| `analytics/` | Telemetry and analytics (shared interface) |
| `tests/` | Concurrency and timing tests |
| `documentation/` | Project documentation |

Each member commits their own work on their development branch and opens a pull request to `main`. Integration and final testing are shared responsibilities.
