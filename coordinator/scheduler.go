package main

import (
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"
)

type QueuedTask struct {
	RunID   string `json:"run_id"`
	TaskID  string `json:"task_id"`
	Command string `json:"command"`
}

type Scheduler struct {
	db        *DB
	taskQueue []QueuedTask
	queueMu   sync.Mutex
}

func NewScheduler(db *DB) *Scheduler {
	return &Scheduler{
		db:        db,
		taskQueue: []QueuedTask{},
	}
}

// Push task to thread-safe queue
func (s *Scheduler) QueueTask(task QueuedTask) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	
	// Check if already queued to prevent duplicates
	for _, t := range s.taskQueue {
		if t.RunID == task.RunID && t.TaskID == task.TaskID {
			return
		}
	}
	
	s.taskQueue = append(s.taskQueue, task)
	log.Printf("[SCHEDULER] Queued Task: Run=%s, Task=%s", task.RunID, task.TaskID)
}

// Pop task for a worker
func (s *Scheduler) PopTask() (QueuedTask, bool) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()

	if len(s.taskQueue) == 0 {
		return QueuedTask{}, false
	}

	task := s.taskQueue[0]
	s.taskQueue = s.taskQueue[1:]
	return task, true
}

func (s *Scheduler) RunLoop() {
	ticker := time.NewTicker(2 * time.Second)
	go func() {
		for range ticker.C {
			s.reconcileRuns()
			s.handleDeadWorkers()
		}
	}()
}

func (s *Scheduler) reconcileRuns() {
	// 1. Query all RUNNING DAG runs
	rows, err := s.db.conn.Query("SELECT run_id, dag_id FROM runs WHERE state = 'RUNNING'")
	if err != nil {
		log.Printf("[ERROR] Scheduler: Failed to query runs: %v", err)
		return
	}
	defer rows.Close()

	type RunRecord struct {
		RunID string
		DAGID string
	}
	var activeRuns []RunRecord
	for rows.Next() {
		var rec RunRecord
		if err := rows.Scan(&rec.RunID, &rec.DAGID); err == nil {
			activeRuns = append(activeRuns, rec)
		}
	}

	for _, run := range activeRuns {
		s.reconcileSingleRun(run.RunID, run.DAGID)
	}
}

func (s *Scheduler) reconcileSingleRun(runID, dagID string) {
	// Fetch DAG definition
	defJSON, err := s.db.GetDAG(dagID)
	if err != nil {
		log.Printf("[ERROR] Scheduler: Failed to fetch DAG %s: %v", dagID, err)
		return
	}

	var dag DAG
	if err := json.Unmarshal([]byte(defJSON), &dag); err != nil {
		log.Printf("[ERROR] Scheduler: Failed to parse DAG %s JSON: %v", dagID, err)
		return
	}

	// Fetch all task states for this run
	rows, err := s.db.conn.Query("SELECT task_id, state, retry_count FROM task_instances WHERE run_id = ?", runID)
	if err != nil {
		log.Printf("[ERROR] Scheduler: Failed to fetch tasks for run %s: %v", runID, err)
		return
	}
	defer rows.Close()

	taskStates := make(map[string]string)
	taskRetries := make(map[string]int)
	for rows.Next() {
		var tid, state string
		var retries int
		if err := rows.Scan(&tid, &state, &retries); err == nil {
			taskStates[tid] = state
			taskRetries[tid] = retries
		}
	}

	allSuccess := true
	anyFailed := false

	// Map of task configs for dependencies
	taskConfigs := make(map[string]Task)
	for _, t := range dag.Tasks {
		taskConfigs[t.ID] = t
	}

	for _, task := range dag.Tasks {
		state := taskStates[task.ID]

		switch state {
		case "SUCCESS":
			// Completed successfully, continue
		case "RUNNING", "QUEUED":
			allSuccess = false
		case "FAILED":
			// Check if we can retry
			if taskRetries[task.ID] < task.Retries {
				allSuccess = false
				// Increment retry and set back to QUEUED
				retryCount, err := s.db.IncrementTaskRetry(runID, task.ID)
				if err != nil {
					log.Printf("[ERROR] Scheduler: Failed to retry task %s: %v", task.ID, err)
					anyFailed = true
					continue
				}
				s.db.UpdateTaskState(runID, task.ID, "QUEUED")
				s.QueueTask(QueuedTask{
					RunID:   runID,
					TaskID:  task.ID,
					Command: task.Command,
				})
				log.Printf("[SCHEDULER] Retrying Task %s (Attempt %d/%d) for run %s", task.ID, retryCount, task.Retries, runID)
			} else {
				anyFailed = true
			}
		case "PENDING":
			allSuccess = false
			// Check dependencies
			depsMet := true
			for _, depID := range task.Dependencies {
				if taskStates[depID] != "SUCCESS" {
					depsMet = false
					break
				}
			}

			if depsMet {
				// Queue it!
				err := s.db.UpdateTaskState(runID, task.ID, "QUEUED")
				if err != nil {
					log.Printf("[ERROR] Scheduler: Failed to mark task %s as QUEUED: %v", task.ID, err)
					continue
				}
				s.QueueTask(QueuedTask{
					RunID:   runID,
					TaskID:  task.ID,
					Command: task.Command,
				})
			}
		}
	}

	if allSuccess {
		s.db.UpdateRunState(runID, "SUCCESS")
		log.Printf("[SCHEDULER] DAG Run %s completed with SUCCESS", runID)
	} else if anyFailed {
		s.db.UpdateRunState(runID, "FAILED")
		log.Printf("[SCHEDULER] DAG Run %s completed with FAILED", runID)
	}
}

func (s *Scheduler) handleDeadWorkers() {
	// Worker heartbeats timeout after 10 seconds
	deadWorkers, err := s.db.MarkDeadWorkers(10.0)
	if err != nil {
		log.Printf("[ERROR] Scheduler: Failed to mark dead workers: %v", err)
		return
	}

	for _, wID := range deadWorkers {
		log.Printf("[SCHEDULER] Worker %s detected as DEAD. Rescheduling its active tasks...", wID)
		
		// Find any tasks running on this worker
		rows, err := s.db.conn.Query("SELECT run_id, task_id FROM task_instances WHERE worker_id = ? AND state = 'RUNNING'", wID)
		if err != nil {
			log.Printf("[ERROR] Scheduler: Failed to query running tasks for worker %s: %v", wID, err)
			continue
		}
		
		type TaskToReschedule struct {
			RunID  string
			TaskID string
		}
		var tasksToReschedule []TaskToReschedule
		for rows.Next() {
			var t TaskToReschedule
			if err := rows.Scan(&t.RunID, &t.TaskID); err == nil {
				tasksToReschedule = append(tasksToReschedule, t)
			}
		}
		rows.Close()

		for _, t := range tasksToReschedule {
			// Set state back to QUEUED
			s.db.UpdateTaskState(t.RunID, t.TaskID, "QUEUED")
			
			// Retrieve task command to re-queue
			defJSON, err := s.db.GetDAG(s.getDAGIDForRun(t.RunID))
			if err == nil {
				var dag DAG
				if json.Unmarshal([]byte(defJSON), &dag) == nil {
					for _, taskConfig := range dag.Tasks {
						if taskConfig.ID == t.TaskID {
							s.QueueTask(QueuedTask{
								RunID:   t.RunID,
								TaskID:  t.TaskID,
								Command: taskConfig.Command,
							})
							break
						}
					}
				}
			}
			log.Printf("[SCHEDULER] Rescheduled Task %s from dead worker %s", t.TaskID, wID)
		}
	}
}

func (s *Scheduler) getDAGIDForRun(runID string) string {
	var dagID string
	s.db.conn.QueryRow("SELECT dag_id FROM runs WHERE run_id = ?", runID).Scan(&dagID)
	return dagID
}
