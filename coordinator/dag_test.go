package main

import (
	"testing"
)

func TestValidateAndSort_Success(t *t.B) {} // benchmark placeholder

func TestValidateAndSort_ValidDAG(t *testing.T) {
	dag := &DAG{
		ID: "valid_pipeline",
		Tasks: []Task{
			{ID: "task_a", Dependencies: []string{}},
			{ID: "task_b", Dependencies: []string{"task_a"}},
			{ID: "task_c", Dependencies: []string{"task_a"}},
			{ID: "task_d", Dependencies: []string{"task_b", "task_c"}},
		},
	}

	order, err := dag.ValidateAndSort()
	if err != nil {
		t.Fatalf("Expected valid DAG to sort, got error: %v", err)
	}

	if len(order) != 4 {
		t.Errorf("Expected 4 tasks in order, got %d", len(order))
	}

	// Verify order requirements:
	// a must be before b and c, and b/c before d.
	positions := make(map[string]int)
	for i, id := range order {
		positions[id] = i
	}

	if positions["task_a"] >= positions["task_b"] {
		t.Error("task_a must run before task_b")
	}
	if positions["task_a"] >= positions["task_c"] {
		t.Error("task_a must run before task_c")
	}
	if positions["task_b"] >= positions["task_d"] {
		t.Error("task_b must run before task_d")
	}
	if positions["task_c"] >= positions["task_d"] {
		t.Error("task_c must run before task_d")
	}
}

func TestValidateAndSort_CyclicDAG(t *testing.T) {
	dag := &DAG{
		ID: "cyclic_pipeline",
		Tasks: []Task{
			{ID: "task_a", Dependencies: []string{"task_c"}}, // Cycle: a -> b -> c -> a
			{ID: "task_b", Dependencies: []string{"task_a"}},
			{ID: "task_c", Dependencies: []string{"task_b"}},
		},
	}

	_, err := dag.ValidateAndSort()
	if err == nil {
		t.Fatal("Expected cyclic DAG to fail validation, but it succeeded")
	}
}

func TestValidateAndSort_UndefinedDependency(t *testing.T) {
	dag := &DAG{
		ID: "missing_dep_pipeline",
		Tasks: []Task{
			{ID: "task_a", Dependencies: []string{"task_nonexistent"}},
		},
	}

	_, err := dag.ValidateAndSort()
	if err == nil {
		t.Fatal("Expected undefined dependency DAG to fail validation, but it succeeded")
	}
}
