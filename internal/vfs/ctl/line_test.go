package ctl

import (
	"bufio"
	"strings"
	"testing"
)

func TestLineBufferBudgetIncludesGrowthAndReleasesOnEveryExit(t *testing.T) {
	t.Parallel()
	for _, input := range []string{strings.Repeat("x", 8192) + "\n", "{}\n", strings.Repeat("x", 4096)} {
		budget := &lineBudget{limit: 8192}
		line, _, err := readBoundedLine(bufio.NewReaderSize(strings.NewReader(input), 4096), 16384, budget)
		if len(input) > 8192 && err == nil {
			t.Fatal("line grew beyond the shared budget")
		}
		if budget.used.Load() != 0 {
			t.Fatalf("unfinished bytes after read = %d", budget.used.Load())
		}
		if len(input) < 8192 && string(line) != strings.TrimSuffix(input, "\n") {
			t.Fatalf("line = %q", line)
		}
	}
}

func TestLineBuffersShareOneBudget(t *testing.T) {
	t.Parallel()
	budget := &lineBudget{limit: 8192}
	if !budget.take(4096) {
		t.Fatal("first buffer was refused")
	}
	defer budget.used.Add(-4096)
	_, _, err := readBoundedLine(bufio.NewReaderSize(strings.NewReader(strings.Repeat("x", 8192)+"\n"), 4096), 16384, budget)
	if err == nil {
		t.Fatal("a second line ignored the first buffer reservation")
	}
	if budget.used.Load() != 4096 {
		t.Fatalf("reservation after refusal = %d", budget.used.Load())
	}
}
