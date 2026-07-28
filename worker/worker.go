package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os/exec"
	"sync"
	"time"
)

type Worker struct {
	ID          string
	Coordinator string
	Capacity    int
	activeTasks int
	taskMutex   sync.Mutex
}

type QueuedTask struct {
	RunID   string `json:"run_id"`
	TaskID  string `json:"task_id"`
	Command string `json:"command"`
}

func generateID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func main() {
	workerID := flag.String("id", "worker_"+generateID(), "Unique ID for the worker node")
	coordURL := flag.String("coordinator", "http://localhost:8002", "Coordinator API address")
	capacity := flag.Int("capacity", 3, "Concurrent task execution capacity")
	flag.Parse()

	w := &Worker{
		ID:          *workerID,
		Coordinator: *coordURL,
		Capacity:    *capacity,
	}

	log.Printf("[WORKER] Starting worker %s (Capacity: %d)...", w.ID, w.Capacity)

	if err := w.register(); err != nil {
		log.Fatalf("[FATAL] Worker registration failed: %v", err)
	}
	log.Printf("[WORKER] Registered successfully with Coordinator at %s", w.Coordinator)

	// Heartbeat loop
	go w.startHeartbeat()

	// Task polling loop
	w.startPollLoop()
}

func (w *Worker) register() error {
	payload, _ := json.Marshal(map[string]interface{}{
		"id":       w.ID,
		"capacity": w.Capacity,
	})

	resp, err := http.Post(w.Coordinator+"/api/workers/register", "application/json", bytes.NewBuffer(payload))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("bad status code: %d, response: %s", resp.StatusCode, string(body))
	}
	return nil
}

func (w *Worker) startHeartbeat() {
	ticker := time.NewTicker(3 * time.Second)
	for range ticker.C {
		w.taskMutex.Lock()
		active := w.activeTasks
		w.taskMutex.Unlock()

		payload, _ := json.Marshal(map[string]interface{}{
			"id":           w.ID,
			"active_tasks": active,
		})

		resp, err := http.Post(w.Coordinator+"/api/workers/heartbeat", "application/json", bytes.NewBuffer(payload))
		if err != nil {
			log.Printf("[WARNING] Heartbeat failed: %v", err)
			continue
		}
		resp.Body.Close()
	}
}

func (w *Worker) startPollLoop() {
	for {
		w.taskMutex.Lock()
		active := w.activeTasks
		w.taskMutex.Unlock()

		if active >= w.Capacity {
			time.Sleep(1 * time.Second) // wait for capacity
			continue
		}

		task, found, err := w.pollTask()
		if err != nil {
			log.Printf("[WARNING] Polling failed: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}

		if !found {
			time.Sleep(1 * time.Second)
			continue
		}

		// Increment capacity count
		w.taskMutex.Lock()
		w.activeTasks++
		w.taskMutex.Unlock()

		log.Printf("[WORKER] Assigned Task: Run=%s, Task=%s", task.RunID, task.TaskID)
		go w.executeTask(task)
	}
}

func (w *Worker) pollTask() (QueuedTask, bool, error) {
	payload, _ := json.Marshal(map[string]string{
		"worker_id": w.ID,
	})

	resp, err := http.Post(w.Coordinator+"/api/workers/poll-task", "application/json", bytes.NewBuffer(payload))
	if err != nil {
		return QueuedTask{}, false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		return QueuedTask{}, false, nil
	}

	if resp.StatusCode != http.StatusOK {
		return QueuedTask{}, false, fmt.Errorf("status code %d", resp.StatusCode)
	}

	var task QueuedTask
	if err := json.NewDecoder(resp.Body).Decode(&task); err != nil {
		return QueuedTask{}, false, err
	}

	return task, true, nil
}

func (w *Worker) executeTask(task QueuedTask) {
	log.Printf("[EXECUTION] Starting execution of Task=%s, Cmd='%s'", task.TaskID, task.Command)
	
	var logBuf bytes.Buffer
	logBuf.WriteString(fmt.Sprintf("[%s] Starting task execution...\n", time.Now().Format(time.RFC3339)))
	logBuf.WriteString(fmt.Sprintf("Command: %s\n\n", task.Command))

	// Spawn command in shell
	cmd := exec.Command("sh", "-c", task.Command)
	
	// Create outputs buffers
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	
	state := "SUCCESS"
	if err != nil {
		state = "FAILED"
		logBuf.WriteString(fmt.Sprintf("\nCommand failed with error: %v\n", err))
	}

	logBuf.WriteString("--- Standard Output ---\n")
	logBuf.Write(stdout.Bytes())
	logBuf.WriteString("\n--- Standard Error ---\n")
	logBuf.Write(stderr.Bytes())
	logBuf.WriteString(fmt.Sprintf("\n[%s] Task execution completed: %s\n", time.Now().Format(time.RFC3339), state))

	log.Printf("[EXECUTION] Task=%s completed with state %s", task.TaskID, state)

	// Send status back to coordinator
	w.sendStatus(task, state, logBuf.String())

	// Decrement active tasks count
	w.taskMutex.Lock()
	w.activeTasks--
	w.taskMutex.Unlock()
}

func (w *Worker) sendStatus(task QueuedTask, state string, logData string) {
	payload, _ := json.Marshal(map[string]interface{}{
		"run_id":    task.RunID,
		"task_id":   task.TaskID,
		"worker_id": w.ID,
		"state":     state,
		"log_data":  logData,
	})

	for i := 0; i < 3; i++ { // Retry 3 times on network failure
		resp, err := http.Post(w.Coordinator+"/api/workers/task-status", "application/json", bytes.NewBuffer(payload))
		if err == nil {
			resp.Body.Close()
			return
		}
		log.Printf("[WARNING] Failed to report status to coordinator (attempt %d/3): %v", i+1, err)
		time.Sleep(1 * time.Second)
	}
}
