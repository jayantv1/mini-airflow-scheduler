package main

import (
	"database/sql"
	"os"
	"path/filepath"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

type DB struct {
	conn *sql.DB
}

func NewDB(dbPath string) (*DB, error) {
	// Create directory if not exists
	dir := filepath.Dir(dbPath)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	conn, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return nil, err
	}

	db := &DB{conn: conn}
	if err := db.createTables(); err != nil {
		conn.Close()
		return nil, err
	}

	return db, nil
}

func (db *DB) Close() error {
	return db.conn.Close()
}

func (db *DB) createTables() error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS dags (
			id TEXT PRIMARY KEY,
			definition_json TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS runs (
			run_id TEXT PRIMARY KEY,
			dag_id TEXT NOT NULL,
			state TEXT NOT NULL,
			start_time TEXT NOT NULL,
			end_time TEXT,
			FOREIGN KEY(dag_id) REFERENCES dags(id)
		)`,
		`CREATE TABLE IF NOT EXISTS task_instances (
			run_id TEXT,
			task_id TEXT,
			state TEXT NOT NULL,
			start_time TEXT,
			end_time TEXT,
			worker_id TEXT,
			retry_count INTEGER DEFAULT 0,
			PRIMARY KEY (run_id, task_id),
			FOREIGN KEY(run_id) REFERENCES runs(run_id)
		)`,
		`CREATE TABLE IF NOT EXISTS workers (
			id TEXT PRIMARY KEY,
			last_heartbeat TEXT NOT NULL,
			capacity INTEGER NOT NULL,
			active_tasks INTEGER NOT NULL,
			status TEXT NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS logs (
			run_id TEXT,
			task_id TEXT,
			log_data TEXT,
			PRIMARY KEY (run_id, task_id)
		)`,
	}

	for _, query := range queries {
		if _, err := db.conn.Exec(query); err != nil {
			return err
		}
	}
	return nil
}

// DAG Methods
func (db *DB) SaveDAG(id string, definitionJSON string) error {
	_, err := db.conn.Exec("INSERT OR REPLACE INTO dags (id, definition_json) VALUES (?, ?)", id, definitionJSON)
	return err
}

func (db *DB) GetDAG(id string) (string, error) {
	var def string
	err := db.conn.QueryRow("SELECT definition_json FROM dags WHERE id = ?", id).Scan(&def)
	return def, err
}

func (db *DB) ListDAGs() ([]string, error) {
	rows, err := db.conn.Query("SELECT id FROM dags")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// Run Methods
func (db *DB) CreateDAGRun(runID, dagID, state string) error {
	startTime := time.Now().Format(time.RFC3339)
	_, err := db.conn.Exec("INSERT INTO runs (run_id, dag_id, state, start_time) VALUES (?, ?, ?, ?)", runID, dagID, state, startTime)
	return err
}

func (db *DB) CreateTaskInstance(runID, taskID, state string) error {
	_, err := db.conn.Exec("INSERT INTO task_instances (run_id, task_id, state) VALUES (?, ?, ?)", runID, taskID, state)
	return err
}

func (db *DB) UpdateRunState(runID, state string) error {
	var query string
	var args []interface{}

	if state == "SUCCESS" || state == "FAILED" {
		query = "UPDATE runs SET state = ?, end_time = ? WHERE run_id = ?"
		args = []interface{}{state, time.Now().Format(time.RFC3339), runID}
	} else {
		query = "UPDATE runs SET state = ? WHERE run_id = ?"
		args = []interface{}{state, runID}
	}

	_, err := db.conn.Exec(query, args...)
	return err
}

func (db *DB) UpdateTaskState(runID, taskID, state string) error {
	var query string
	var args []interface{}

	if state == "RUNNING" {
		query = "UPDATE task_instances SET state = ?, start_time = ? WHERE run_id = ? AND task_id = ?"
		args = []interface{}{state, time.Now().Format(time.RFC3339), runID, taskID}
	} else if state == "SUCCESS" || state == "FAILED" {
		query = "UPDATE task_instances SET state = ?, end_time = ? WHERE run_id = ? AND task_id = ?"
		args = []interface{}{state, time.Now().Format(time.RFC3339), runID, taskID}
	} else {
		query = "UPDATE task_instances SET state = ? WHERE run_id = ? AND task_id = ?"
		args = []interface{}{state, runID, taskID}
	}

	_, err := db.conn.Exec(query, args...)
	return err
}

func (db *DB) AssignTask(runID, taskID, workerID string) error {
	_, err := db.conn.Exec("UPDATE task_instances SET state = 'RUNNING', worker_id = ?, start_time = ? WHERE run_id = ? AND task_id = ?",
		workerID, time.Now().Format(time.RFC3339), runID, taskID)
	return err
}

func (db *DB) IncrementTaskRetry(runID, taskID string) (int, error) {
	_, err := db.conn.Exec("UPDATE task_instances SET retry_count = retry_count + 1 WHERE run_id = ? AND task_id = ?", runID, taskID)
	if err != nil {
		return 0, err
	}
	var count int
	err = db.conn.QueryRow("SELECT retry_count FROM task_instances WHERE run_id = ? AND task_id = ?", runID, taskID).Scan(&count)
	return count, err
}

// Log Methods
func (db *DB) WriteTaskLog(runID, taskID, logData string) error {
	_, err := db.conn.Exec("INSERT OR REPLACE INTO logs (run_id, task_id, log_data) VALUES (?, ?, ?)", runID, taskID, logData)
	return err
}

func (db *DB) GetTaskLog(runID, taskID string) (string, error) {
	var logData string
	err := db.conn.QueryRow("SELECT log_data FROM logs WHERE run_id = ? AND task_id = ?", runID, taskID).Scan(&logData)
	if err == sql.ErrNoRows {
		return "", nil
	}
	return logData, err
}

// Worker Methods
func (db *DB) RegisterWorker(id string, capacity int) error {
	hb := time.Now().Format(time.RFC3339)
	_, err := db.conn.Exec("INSERT OR REPLACE INTO workers (id, last_heartbeat, capacity, active_tasks, status) VALUES (?, ?, ?, 0, 'ONLINE')",
		id, hb, capacity)
	return err
}

func (db *DB) RecordHeartbeat(id string, activeTasks int) error {
	hb := time.Now().Format(time.RFC3339)
	_, err := db.conn.Exec("UPDATE workers SET last_heartbeat = ?, active_tasks = ?, status = 'ONLINE' WHERE id = ?",
		hb, activeTasks, id)
	return err
}

func (db *DB) MarkDeadWorkers(timeoutSeconds float64) ([]string, error) {
	limitTime := time.Now().Add(-time.Duration(timeoutSeconds) * time.Second).Format(time.RFC3339)
	
	rows, err := db.conn.Query("SELECT id FROM workers WHERE last_heartbeat < ? AND status = 'ONLINE'", limitTime)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var deadWorkerIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		deadWorkerIDs = append(deadWorkerIDs, id)
	}

	if len(deadWorkerIDs) > 0 {
		// Update status in DB
		_, err = db.conn.Exec("UPDATE workers SET status = 'DEAD' WHERE last_heartbeat < ? AND status = 'ONLINE'", limitTime)
		if err != nil {
			return nil, err
		}
	}

	return deadWorkerIDs, nil
}
