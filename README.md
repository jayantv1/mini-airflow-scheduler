# Mini Airflow: Distributed Task Scheduler

A lightweight, high-performance distributed task scheduler designed to manage Directed Acyclic Graphs (DAGs) of tasks. Built in **Go** to leverage native concurrency, goroutines, and network performance. It supports topological task sorting, concurrent execution, real-time worker heartbeats, automated task retries, high availability (HA) reschedule recovery for crashed workers, and a dark glassmorphic monitor dashboard.

This repository demonstrates skills in distributed systems engineering (consensus, heartbeat monitors, scheduling theory), software engineering (Go systems programming, concurrency control), and database design.

---

## System Architecture

```
                 +----------------------------------------+
                 |             Web Dashboard              |
                 |      (UI for monitoring DAG runs,     |
                 |      worker health, & live logs)       |
                 +-------------------+--------------------+
                                     |
                                     | HTTP REST
                                     v
+-----------------------------------------------------------------+
| COORDINATOR CONTROL PLANE (Go Server on Port 8002)              |
|                                                                 |
|  - DAG Registry: Upload & validate DAGs (check for cycles)      |
|  - Scheduler Loop: Topological dependency resolver              |
|  - Task Dispatch Queue: Manages queued tasks                    |
|  - Heartbeat Monitor: Detects and reschedules dead worker tasks |
|  - Database: Persists state to SQLite (data/airflow.db)         |
+-----------------------------------------------------------------+
          ^                          ^                          ^
          | HTTP (Register)          | HTTP (Poll Task)         | HTTP (Logs)
          | HTTP (Heartbeat)         | HTTP (Report Status)     |
          v                          v                          v
+------------------+       +------------------+       +------------------+
|   Worker Node 1  |       |   Worker Node 2  |       |   Worker Node 3  |
|  (Go Exec Daemon)|       |  (Go Exec Daemon)|       |  (Go Exec Daemon)|
+------------------+       +------------------+       +------------------+
```

---

## Core Distributed Features

### 1. Topological Sorting & Cyclic Validation
To ensure tasks execute in correct dependency order and prevent infinite execution deadlock loops, the coordinator validates every uploaded DAG using **Kahn's Topological Sorting Algorithm**.
- If a task depends on an undefined node, or if there is a dependency cycle (e.g. $A \to B \to C \to A$), the coordinator rejects the DAG registration with a `400 Bad Request` explaining the exact validation failure.

### 2. High Availability (HA) & Worker Crash Rescheduling
- **Heartbeat Checks**: Workers send heartbeats to the coordinator every 3 seconds. The coordinator runs a background thread tracking these heartbeats.
- **Failover Recovery**: If a worker fails to send a heartbeat for more than 10 seconds, the coordinator flags the worker as `DEAD` and automatically queries SQLite for any tasks marked `RUNNING` on that node. Those interrupted tasks are immediately reset back to `QUEUED` so they can be picked up and executed by other active workers.

### 3. Automated Retry Policies
Each task in a DAG can be configured with individual retry thresholds and delays. If a task execution fails (non-zero process exit code), the coordinator increments its retry count and re-queues it until the limit is exceeded.

---

## Project Structure

```
mini-airflow/
├── go.mod                      # Go module definition
├── README.md                   # Math & architecture design doc
├── dags/                       # Pre-defined JSON DAG templates
│   ├── etl_pipeline.json       # Parallel download/cleanup ETL pipeline
│   └── backup.json             # Serial database backup pipeline
├── coordinator/                # Control plane source
│   ├── db.go                   # SQLite engine schemas & operations
│   ├── dag.go                  # DAG & Task models; Kahn's validation
│   ├── dag_test.go             # Unit tests checking cyclic validations
│   ├── scheduler.go            # Scheduler loops & dead-worker recovery
│   ├── main.go                 # Router setups & Worker REST routes
│   └── static/                 # Web assets
│       ├── index.html          # Glassmorphic HTML UI
│       ├── style.css           # Vanilla CSS dashboard styling
│       └── app.js              # Polling, SVG rendering, & log fetcher
└── worker/                     # Execution plane source
    └── worker.go               # Worker registration, poll daemon, & process runner
```

---

## Getting Started

### 1. Compile the Coordinator & Worker
Compile the Go binaries:
```bash
# Build Coordinator Control Plane
go build -o bin/coordinator ./coordinator

# Build Worker Execution Plane
go build -o bin/worker ./worker
```

### 2. Start the Coordinator Control Plane
Run the coordinator binary:
```bash
./bin/coordinator
```
*(Automatically creates `data/airflow.db` SQLite file on startup and opens HTTP port **`8002`**)*.

### 3. Start Worker Nodes (Execution Plane)
Open a new terminal tab and start a worker:
```bash
./bin/worker --id worker_alpha --capacity 3
```
*(You can spin up multiple workers with different `--id` strings to verify distributed task scheduling and load balancing).*

### 4. Upload and Trigger DAGs
Register the example ETL pipeline DAG:
```bash
curl -X POST -H "Content-Type: application/json" -d @dags/etl_pipeline.json http://localhost:8002/api/dags
```
Trigger the DAG run:
```bash
curl -X POST "http://localhost:8002/api/dags/trigger?dag_id=etl_pipeline"
```

### 5. Open Dashboard
Open **`http://localhost:8002`** in your browser. You can inspect runs, monitor worker health, trigger DAG runs, and view live log terminal outputs.
