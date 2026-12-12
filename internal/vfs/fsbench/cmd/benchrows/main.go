// Command benchrows reads the output of go test -bench for BenchmarkMountedLower and prints, for each row, the median
// time of the node bridge, of the raw bridge and of the in-tree server and the change of each against the node bridge. It
// fails unless every row has the wanted number of samples for every server.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
)

var rowRE = regexp.MustCompile(`^BenchmarkMountedLower/(\S+?)/(fs|raw|intree)-\d+\s+\d+\s+(\d+) ns/op`)

func main() {
	samples := flag.Int("samples", 3, "samples wanted for each row and bridge")
	rows := flag.String("rows", "stat-first,readdir,read", "comma-separated rows that must be present")
	flag.Parse()
	if err := run(os.Stdin, os.Stdout, *samples, strings.Split(*rows, ",")); err != nil {
		fmt.Fprintln(os.Stderr, "benchrows:", err)
		os.Exit(1)
	}
}

func run(in io.Reader, out io.Writer, samples int, rows []string) error {
	got := map[[2]string][]float64{}
	sc := bufio.NewScanner(in)
	for sc.Scan() {
		line := sc.Text()
		fmt.Fprintln(out, line)
		if m := rowRE.FindStringSubmatch(line); m != nil {
			ns, _ := strconv.ParseFloat(m[3], 64)
			k := [2]string{m[1], m[2]}
			got[k] = append(got[k], ns)
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	fmt.Fprintln(out, "row, fs median ms, raw median ms, raw vs fs, intree median ms, intree vs fs")
	for _, r := range rows {
		var med [3]float64
		for i, b := range []string{"fs", "raw", "intree"} {
			v := got[[2]string{r, b}]
			if len(v) != samples {
				return fmt.Errorf("row %s bridge %s has %d samples, want %d", r, b, len(v), samples)
			}
			med[i] = median(v)
		}
		fmt.Fprintf(out, "%s, %.1f, %.1f, %+.1f%%, %.1f, %+.1f%%\n", r, med[0]/1e6, med[1]/1e6, 100*(med[1]/med[0]-1), med[2]/1e6, 100*(med[2]/med[0]-1))
	}
	return nil
}

func median(v []float64) float64 {
	v = slices.Clone(v)
	sort.Float64s(v)
	return v[len(v)/2]
}
