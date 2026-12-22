package bitci

// A task names the labels it requires. A machine only claims the tasks whose
// labels it has: its OS, its architecture, docker when the daemon answers, and
// whatever its owner declares (for example browser).

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// busyLoadPerCPU stops a runner from taking more work on an already loaded machine.
const busyLoadPerCPU = 1.5

var dockerAvailable = sync.OnceValue(func() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return exec.CommandContext(ctx, "docker", "version").Run() == nil
})

func hostLabels(extra []string) []string {
	labels := append([]string{runtime.GOOS, runtime.GOARCH}, extra...)
	if dockerAvailable() {
		labels = append(labels, "docker")
	}
	return labels
}

func hasLabels(labels, required []string) bool {
	for _, label := range required {
		if !slices.Contains(labels, label) {
			return false
		}
	}
	return true
}

func validLabel(label string) bool {
	return label != "" && len(label) <= 32 && strings.Trim(label, "abcdefghijklmnopqrstuvwxyz0123456789._-") == ""
}

// ParseLabels splits a comma-separated label list.
func ParseLabels(list string) ([]string, error) {
	if list == "" {
		return nil, nil
	}
	labels := strings.Split(list, ",")
	for _, label := range labels {
		if !validLabel(label) {
			return nil, fmt.Errorf("label %q must be lowercase letters, digits, dot, dash, or underscore", label)
		}
	}
	return labels, nil
}

// loadAverage is the one minute load, or zero when the system does not say.
func loadAverage() float64 {
	var data []byte
	var err error
	if runtime.GOOS == "linux" {
		data, err = os.ReadFile("/proc/loadavg")
	} else {
		data, err = exec.Command("sysctl", "-n", "vm.loadavg").Output()
	}
	if err != nil {
		return 0
	}
	return parseLoad(string(data))
}

// parseLoad reads the first number of "0.5 0.4 0.3 ..." or "{ 0.5 0.4 0.3 }".
func parseLoad(value string) float64 {
	fields := strings.Fields(strings.Trim(strings.TrimSpace(value), "{}"))
	if len(fields) == 0 {
		return 0
	}
	load, _ := strconv.ParseFloat(fields[0], 64)
	return load
}
