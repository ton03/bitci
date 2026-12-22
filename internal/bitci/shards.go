package bitci

// A task with "shards": N becomes N jobs that any machine can take, and each
// job may keep downloads in a per-machine cache directory.

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	maxShards   = 64
	cacheMarker = "${BITCI_CACHE_DIR}"
)

// shardNumbers is 1..N, or a single zero for a task that is not sharded.
func shardNumbers(task Task) []int {
	if task.Shards < 2 {
		return []int{0}
	}
	numbers := make([]int, task.Shards)
	for index := range numbers {
		numbers[index] = index + 1
	}
	return numbers
}

func shardKey(task string, shard int) string {
	return task + "/" + strconv.Itoa(shard)
}

// addTaskEnvironment adds the shard position and the task's cache variables to
// a job's environment. The cache is never pruned; delete it to reclaim space.
func (controller *Controller) addTaskEnvironment(environment map[string]string, job Job, task Task) error {
	if job.Shard > 0 {
		environment["BITCI_SHARD"] = strconv.Itoa(job.Shard)
		environment["BITCI_SHARDS"] = strconv.Itoa(task.Shards)
	}
	cache := controller.cacheDir
	if cache == "" {
		cache = filepath.Join(controller.stateDir, "cache")
	}
	if err := os.MkdirAll(cache, 0o700); err != nil {
		return err
	}
	environment["BITCI_CACHE_DIR"] = cache
	for name, value := range task.Env {
		if strings.Contains(value, cacheMarker) {
			environment[name] = strings.ReplaceAll(value, cacheMarker, cache)
		}
	}
	return nil
}
