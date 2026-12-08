package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: motte-npackbench roundtrip|store [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "roundtrip":
		err = roundtrip(os.Args[2:])
	case "store":
		err = storeBench(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "motte-npackbench:", err)
		os.Exit(1)
	}
}
