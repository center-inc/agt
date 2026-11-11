//go:build darwin

// agtop is top(1) for AI agents: a live monitor over a mounted agt tree.
package main

import (
	"fmt"
	"os"

	"github.com/center-inc/agt/internal/agtop"
	"github.com/center-inc/agt/internal/daemon"
	"github.com/center-inc/agt/internal/version"
)

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "--version" || os.Args[1] == "-version") {
		fmt.Println(version.String("agtop"))
		return
	}
	if err := agtop.Main(os.Args[1:], daemon.DefaultMountPoint()); err != nil {
		fmt.Fprintf(os.Stderr, "agtop: %v\n", err)
		os.Exit(1)
	}
}
