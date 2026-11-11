// Package version reports the build version shared by agt, agtd and agtop.
package version

import (
	"fmt"
	"runtime"
	"runtime/debug"
)

// Version is stamped at build time by the Makefile:
//
//	-ldflags "-X github.com/center-inc/agt/internal/version.Version=v0.1.0"
//
// Unstamped builds fall back to the module version (`go install ...@v0.1.0`)
// or the VCS revision recorded by the Go toolchain.
var Version = ""

// Get returns the best available version string.
func Get() string {
	if Version != "" {
		return Version
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}
	if v := info.Main.Version; v != "" && v != "(devel)" {
		return v
	}
	var rev, dirty string
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			rev = s.Value
		case "vcs.modified":
			if s.Value == "true" {
				dirty = "-dirty"
			}
		}
	}
	if rev != "" {
		if len(rev) > 12 {
			rev = rev[:12]
		}
		return "dev-" + rev + dirty
	}
	return "dev"
}

// String formats "<name> <version> (<go version> <os>/<arch>)".
func String(name string) string {
	return fmt.Sprintf("%s %s (%s %s/%s)", name, Get(), runtime.Version(), runtime.GOOS, runtime.GOARCH)
}
