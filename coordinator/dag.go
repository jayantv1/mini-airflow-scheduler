package main

import (
	"fmt"
)

type Task struct {
	ID           string   `json:"id"`
	Type         string   `json:"type"` // e.g. "shell"
	Command      string   `json:"command"`
	Dependencies []string `json:"dependencies"` // Task IDs that MUST run before this one
	Retries      int      `json:"retries"`      // Number of retries on failure
	RetryDelay   int      `json:"retry_delay"`  // Seconds to wait before retry
}

type DAG struct {
	ID       string `json:"id"`
	Schedule string `json:"schedule"` // e.g. cron
	Tasks    []Task `json:"tasks"`
}

type TaskInstance struct {
	RunID      string `json:"run_id"`
	TaskID     string `json:"task_id"`
	State      string `json:"state"` // "QUEUED", "RUNNING", "SUCCESS", "FAILED"
	StartTime  string `json:"start_time"`
	EndTime    string `json:"end_time"`
	WorkerID   string `json:"worker_id"`
	RetryCount int    `json:"retry_count"`
}

type DAGRun struct {
	RunID     string         `json:"run_id"`
	DAGID     string         `json:"dag_id"`
	State     string         `json:"state"` // "RUNNING", "SUCCESS", "FAILED"
	StartTime string         `json:"start_time"`
	EndTime   string         `json:"end_time"`
	Tasks     []TaskInstance `json:"tasks"`
}

// Validate topological sorting and check for cyclic dependencies.
// Returns task execution order, or error if cycle detected.
func (dag *DAG) ValidateAndSort() ([]string, error) {
	// 1. Build adjacency list and in-degree map
	adj := make(map[string][]string)
	inDegree := make(map[string]int)
	
	// Pre-populate keys for all tasks
	for _, t := range dag.Tasks {
		inDegree[t.ID] = 0
		adj[t.ID] = []string{}
	}

	for _, t := range dag.Tasks {
		for _, dep := range t.Dependencies {
			// Verify dependency exists in the DAG
			if _, exists := inDegree[dep]; !exists {
				return nil, fmt.Errorf("task %s has undefined dependency: %s", t.ID, dep)
			}
			
			// dep must run BEFORE t.
			// So edge is: dep -> t
			adj[dep] = append(adj[dep], t.ID)
			inDegree[t.ID]++
		}
	}

	// 2. Queue nodes with in-degree = 0
	var queue []string
	for id, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, id)
		}
	}

	var order []string
	// 3. Process queue
	for len(queue) > 0 {
		u := queue[0]
		queue = queue[1:]
		order = append(order, u)

		for _, v := range adj[u] {
			inDegree[v]--
			if inDegree[v] == 0 {
				queue = append(queue, v)
			}
		}
	}

	// 4. Cycle detection check
	if len(order) != len(dag.Tasks) {
		return nil, fmt.Errorf("cyclic dependency detected in DAG %s", dag.ID)
	}

	return order, nil
}
