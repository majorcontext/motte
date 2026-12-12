package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestBenchrowsPrintsMediansAndRefusesMissingSamples(t *testing.T) {
	t.Parallel()
	var in strings.Builder
	for _, ns := range []string{"100", "300", "200"} {
		in.WriteString("BenchmarkMountedLower/read/fs-4  1  " + ns + "000000 ns/op\n")
		in.WriteString("BenchmarkMountedLower/read/raw-4  1  " + ns + "000000 ns/op\n")
		in.WriteString("BenchmarkMountedLower/read/intree-4  1  " + ns + "000000 ns/op\n")
	}
	var out bytes.Buffer
	if err := run(strings.NewReader(in.String()), &out, 3, []string{"read"}); err != nil || !strings.Contains(out.String(), "read, 200.0, 200.0, +0.0%, 200.0, +0.0%") {
		t.Errorf("run = %v\n%s", err, out.String())
	}
	if err := run(strings.NewReader(in.String()), &out, 3, []string{"read", "readdir"}); err == nil {
		t.Error("a row with no samples passed")
	}
}
