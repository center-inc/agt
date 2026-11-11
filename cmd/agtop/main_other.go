//go:build !darwin

package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "agtop currently supports macOS only (it relies on the macOS NFS client, networksetup and the Keychain).")
	os.Exit(1)
}
