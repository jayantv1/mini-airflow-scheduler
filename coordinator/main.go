package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

var (
	db        *DB
	scheduler *Scheduler
)

func generateID() string {
	b := make([]byte, 6)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func main() {
	var err error
	db, err = NewDB("data/airflow.db")
	if err != nil {
		log.Fatalf("[FATAL] Failed to initialize SQLite database: %v", err)
	}
	defer db.Close()

	scheduler = NewScheduler(db)
	scheduler.RunLoop()

	// Setup API routes
	http.HandleFunc("/api/dags", handleDAGs)
	http.HandleFunc("/api/dags/trigger", handleTriggerDAG)
	http.HandleFunc("/api/runs", handleRuns)
	http.HandleFunc("/api/runs/details", handleRunDetails)
	http.HandleFunc("/api/runs/logs", handleRunLogs)
	
	// Worker endpoints
	http.HandleFunc("/api/workers/register", handleWorkerRegister)
	http.HandleFunc("/api/workers/heartbeat", handleWorkerHeartbeat)
	http.HandleFunc("/api/workers/poll-task", handleWorkerPollTask)
	http.HandleFunc("/api/workers/task-status", handleWorkerTaskStatus)
	http.HandleFunc("/api/workers", handleListWorkers)

	// Static UI assets
	fs := http.FileServer(http.Dir("coordinator/static"))
	http.Handle("/static/", http.StripPrefix("/static/", fs))
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.ServeFile(w, r, "coordinator/static/index.html")
			return
		}
		http.NotFound(w, r)
	})

	log.Printf("[INFO] Mini Airflow Coordinator starting on http://localhost:8002")
	if err := http.ListenAndServe(":8002", nil); err != nil {
		log.Fatalf("[FATAL] Server failed: %v", err)
	}
}

// REST Route Handlers
func handleDAGs(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	
	if r.Method == http.MethodGet {
		dags, err := db.ListDAGs()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		
		// Fetch detail for each DAG
		var list []DAG
		for _, id := range dags {
			defJSON, err := db.GetDAG(id)
			if err == nil {
				var dag DAG
				if json.Unmarshal([]byte(defJSON), &dag) == nil {
					list = append(list, dag)
				}
			}
		}
		json.NewEncoder(w).Encode(list)
		return
	}

	if r.Method == http.MethodPost {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "Failed to read body", http.StatusBadRequest)
			return
		}

		var dag DAG
		if err := json.Unmarshal(body, &dag); err != nil {
			http.Error(w, "Invalid JSON DAG format", http.StatusBadRequest)
			return
		}

		if dag.ID == "" {
			http.Error(w, "DAG ID is required", http.StatusBadRequest)
			return
		}

		// Validation: check for cycles
		if _, err := dag.ValidateAndSort(); err != nil {
			http.Error(w, fmt.Sprintf("DAG validation failed: %v", err), http.StatusBadRequest)
			return
		}

		// Save to SQLite
		if err := db.SaveDAG(dag.ID, string(body)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]string{"status": "registered", "dag_id": dag.ID})
		return
	}

	http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
}

func handleTriggerDAG(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	dagID := r.URL.Query().Get("dag_id")
	if dagID == "" {
		http.Error(w, "dag_id query param is required", http.StatusBadRequest)
		return
	}

	defJSON, err := db.GetDAG(dagID)
	if err != nil {
		http.Error(w, fmt.Sprintf("DAG %s not found", dagID), http.StatusNotFound)
		return
	}

	var dag DAG
	json.Unmarshal([]byte(defJSON), &dag)

	runID := "run_" + generateID()
	
	// Create DAG run in runs table
	if err := db.CreateDAGRun(runID, dagID, "RUNNING"); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Create task instances
	for _, t := range dag.Tasks {
		state := "PENDING"
		if len(t.Dependencies) == 0 {
			state = "QUEUED"
			// Queue task immediately
			scheduler.QueueTask(QueuedTask{
				RunID:   runID,
				TaskID:  t.ID,
				Command: t.Command,
			})
		}
		db.CreateTaskInstance(runID, t.ID, state)
	}

	json.NewEncoder(w).Encode(map[string]string{"status": "triggered", "run_id": runID})
}

func handleRuns(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	rows, err := db.conn.Query("SELECT run_id, dag_id, state, start_time, end_time FROM runs ORDER BY start_time DESC")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	var runs []DAGRun
	for rows.Next() {
		var run DAGRun
		var endTime sql.NullString
		if err := rows.Scan(&run.RunID, &run.DAGID, &run.State, &run.StartTime, &endTime); err == nil {
			if endTime.Valid {
				run.EndTime = endTime.String
			}
			runs = append(runs, run)
		}
	}
	json.NewEncoder(w).Encode(runs)
}

func handleRunDetails(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	runID := r.URL.Query().Get("run_id")
	if runID == "" {
		http.Error(w, "run_id parameter required", http.StatusBadRequest)
		return
	}

	rows, err := db.conn.Query("SELECT task_id, state, start_time, end_time, worker_id, retry_count FROM task_instances WHERE run_id = ?", runID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	var tasks []TaskInstance
	for rows.Next() {
		var t TaskInstance
		var st, et, wid sql.NullString
		if err := rows.Scan(&t.TaskID, &t.State, &st, &et, &wid, &t.RetryCount); err == nil {
			t.RunID = runID
			if st.Valid { t.StartTime = st.String }
			if et.Valid { t.EndTime = et.String }
			if wid.Valid { t.WorkerID = wid.String }
			tasks = append(tasks, t)
		}
	}

	json.NewEncoder(w).Encode(tasks)
}

func handleRunLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	runID := r.URL.Query().Get("run_id")
	taskID := r.URL.Query().Get("task_id")
	if runID == "" || taskID == "" {
		http.Error(w, "run_id and task_id parameters required", http.StatusBadRequest)
		return
	}

	logs, err := db.GetTaskLog(runID, taskID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Write([]byte(logs))
}

// Worker Registrations & Task pull
type RegisterReq struct {
	ID       string `json:"id"`
	Capacity int    `json:"capacity"`
}

func handleWorkerRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req RegisterReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}

	if err := db.RegisterWorker(req.ID, req.Capacity); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

type HeartbeatReq struct {
	ID          string `json:"id"`
	ActiveTasks int    `json:"active_tasks"`
}

func handleWorkerHeartbeat(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req HeartbeatReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}

	if err := db.RecordHeartbeat(req.ID, req.ActiveTasks); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func handleWorkerPollTask(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		WorkerID string `json:"worker_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}

	task, ok := scheduler.PopTask()
	if !ok {
		w.WriteHeader(http.StatusNoContent) // No tasks available
		return
	}

	// Assign task to worker in database
	if err := db.AssignTask(task.RunID, task.TaskID, req.WorkerID); err != nil {
		// Put back to queue if db update fails
		scheduler.QueueTask(task)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	json.NewEncoder(w).Encode(task)
}

type TaskStatusReq struct {
	RunID    string `json:"run_id"`
	TaskID   string `json:"task_id"`
	WorkerID string `json:"worker_id"`
	State    string `json:"state"` // "SUCCESS" or "FAILED"
	LogData  string `json:"log_data"`
}

func handleWorkerTaskStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req TaskStatusReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}

	// Save task status
	if err := db.UpdateTaskState(req.RunID, req.TaskID, req.State); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Write logs
	db.WriteTaskLog(req.RunID, req.TaskID, req.LogData)
	w.WriteHeader(http.StatusOK)
}

func handleListWorkers(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	rows, err := db.conn.Query("SELECT id, last_heartbeat, capacity, active_tasks, status FROM workers ORDER BY id")
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	type WorkerDetail struct {
		ID            string `json:"id"`
		LastHeartbeat string `json:"last_heartbeat"`
		Capacity      int    `json:"capacity"`
		ActiveTasks   int    `json:"active_tasks"`
		Status        string `json:"status"`
	}

	var list []WorkerDetail
	for rows.Next() {
		var w WorkerDetail
		if err := rows.Scan(&w.ID, &w.LastHeartbeat, &w.Capacity, &w.ActiveTasks, &w.Status); err == nil {
			// Calculate if heartbeats are actually dead locally to update UI status
			t, parseErr := time.Parse(time.RFC3339, w.LastHeartbeat)
			if parseErr == nil && time.Since(t) > 10*time.Second && w.Status == "ONLINE" {
				w.Status = "DEAD"
			}
			list = append(list, w)
		}
	}
	json.NewEncoder(w).Encode(list)
}
// Helper to fix headers returning status 200 explicitly
func (db *DB) checkOk(w http.ResponseWriter) {
	w.WriteHeader(http.StatusOK)
}
