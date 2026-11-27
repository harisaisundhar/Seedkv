package main

import (
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"
)

// envInfo is the environment block every results file carries.
func envInfo() map[string]any {
	return map[string]any{
		"date":    time.Now().UTC().Format(time.RFC3339),
		"version": version,
		"go":      runtime.Version(),
		"os":      runtime.GOOS + "/" + runtime.GOARCH,
		"cpu":     cpuModel(),
		"cores":   runtime.NumCPU(),
		"commit":  gitCommit(),
	}
}

func cpuModel() string {
	switch runtime.GOOS {
	case "darwin":
		if b, err := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output(); err == nil {
			return strings.TrimSpace(string(b))
		}
	case "linux":
		if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
			for _, l := range strings.Split(string(b), "\n") {
				if k, v, ok := strings.Cut(l, ":"); ok && strings.TrimSpace(k) == "model name" {
					return strings.TrimSpace(v)
				}
			}
		}
	}
	return "unknown"
}

func gitCommit() string {
	b, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return "untracked"
	}
	return strings.TrimSpace(string(b))
}
