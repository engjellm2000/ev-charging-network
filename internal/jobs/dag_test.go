package jobs

import (
	"strings"
	"testing"
)

func TestTopoSortOrdersDependencies(t *testing.T) {
	tasks := []Task{
		{Name: "report", After: []string{"hour"}},
		{Name: "retention", After: []string{"minute"}},
		{Name: "hour", After: []string{"minute"}},
		{Name: "minute", After: []string{"partitions"}},
		{Name: "partitions"},
		{Name: "prune"},
	}
	got, err := TopoSort(tasks)
	if err != nil {
		t.Fatal(err)
	}
	pos := map[string]int{}
	for i, task := range got {
		pos[task.Name] = i
	}
	for _, task := range tasks {
		for _, dep := range task.After {
			if pos[dep] >= pos[task.Name] {
				t.Fatalf("%s placed before its dependency %s: %v", task.Name, dep, names(got))
			}
		}
	}
}

func TestTopoSortDetectsCycle(t *testing.T) {
	_, err := TopoSort([]Task{
		{Name: "a", After: []string{"c"}},
		{Name: "b", After: []string{"a"}},
		{Name: "c", After: []string{"b"}},
		{Name: "d"},
	})
	if err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("want cycle error, got %v", err)
	}
}

func TestTopoSortUnknownDependency(t *testing.T) {
	if _, err := TopoSort([]Task{{Name: "a", After: []string{"ghost"}}}); err == nil {
		t.Fatal("want error for unknown dependency")
	}
}

func names(ts []Task) []string {
	var out []string
	for _, t := range ts {
		out = append(out, t.Name)
	}
	return out
}
