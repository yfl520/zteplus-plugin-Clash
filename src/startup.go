package main

import (
	"runtime"
	"runtime/debug"
)

// Establish the former launcher's limits before main loads configuration.
func init() {
	runtime.GOMAXPROCS(1)
	debug.SetGCPercent(60)
	debug.SetMemoryLimit(19 << 20)
}
