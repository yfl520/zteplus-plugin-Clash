package main

import (
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

func TestDirectEntryStartupParameters(t *testing.T) {
	if os.Getenv("LANROUTE_STARTUP_CHILD") == "1" {
		if got := runtime.GOMAXPROCS(0); got != 1 {
			t.Fatalf("GOMAXPROCS=%d", got)
		}
		if got := debug.SetGCPercent(60); got != 60 {
			t.Fatalf("GOGC=%d", got)
		}
		if got := debug.SetMemoryLimit(19 << 20); got != 19<<20 {
			t.Fatalf("limit=%d", got)
		}
		a := fixture(t)
		defer a.shutdown()
		for _, tc := range []struct {
			kib, slots int
			limit      int64
		}{
			{256 * 1024, 64, 19 << 20},
			{412 * 1024, 160, 28 << 20},
			{727 * 1024, 160, 28 << 20},
		} {
			a.applyResources(tc.kib)
			if cap(a.slots) != tc.slots || debug.SetMemoryLimit(tc.limit) != tc.limit {
				t.Fatalf("resource profile mismatch at %d KiB", tc.kib)
			}
		}
		return
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^TestDirectEntryStartupParameters$", "-test.count=1")
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, "GOMAXPROCS=") && !strings.HasPrefix(v, "GOGC=") && !strings.HasPrefix(v, "GOMEMLIMIT=") && !strings.HasPrefix(v, "LANROUTE_STARTUP_CHILD=") {
			cmd.Env = append(cmd.Env, v)
		}
	}
	cmd.Env = append(cmd.Env, "LANROUTE_STARTUP_CHILD=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("direct startup: %v\n%s", err, out)
	}
}
