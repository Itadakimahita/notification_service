package main

import (
	"fmt"
	"os"
)

// main dispatches to the benchmark server, the load client or the report builder.
func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: protobench server|client|report [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "server":
		err = runServer(os.Args[2:])
	case "client":
		err = runClient(os.Args[2:])
	case "report":
		err = runReport(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
