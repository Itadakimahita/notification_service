package main

import (
	"fmt"
	"os"
)

// main dispatches the SIS #3 database benchmark commands.
func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: dbbench pg-seed|pg-step|run|explain|retention|scylla-seed|scylla-trace [flags]")
		os.Exit(2)
	}
	cmds := map[string]func([]string) error{
		"pg-seed": pgSeed, "pg-step": pgStep, "run": runBench, "explain": explain, "retention": pgRetention,
		"scylla-seed": scyllaSeed, "scylla-trace": scyllaTrace, "report": report,
	}
	cmd, ok := cmds[os.Args[1]]
	if !ok {
		fmt.Fprintln(os.Stderr, "unknown command", os.Args[1])
		os.Exit(2)
	}
	if err := cmd(os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
