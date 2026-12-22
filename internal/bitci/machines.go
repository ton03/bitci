package bitci

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

type machine struct {
	Name     string
	Status   string
	Seen     string
	Labels   string
	Running  []string
	Slots    int
	DiskFree string
}

func jobLabel(job Job) string {
	label := fmt.Sprintf("#%d %s", job.ID, job.Task)
	if job.Shard > 0 {
		label += fmt.Sprintf(" · shard %d", job.Shard)
	}
	return label
}

// seeRunner records what a runner reported with its latest request for work.
func (controller *Controller) seeRunner(request claimRequest) error {
	_, err := controller.db.Exec("INSERT INTO runners(name, labels, slots, free_bytes, busy, seen) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(name) DO UPDATE SET labels = excluded.labels, slots = excluded.slots, free_bytes = excluded.free_bytes, busy = excluded.busy, seen = excluded.seen",
		request.Runner, strings.Join(request.Labels, ", "), request.Slots, int64(request.FreeBytes), request.Busy, time.Now().UnixMilli())
	return err
}

// machines lists the coordinator first, then every runner that ever asked for
// work, with the jobs each one is running now.
func (controller *Controller) machines(now time.Time, jobs []Job) ([]machine, error) {
	running := map[string][]string{}
	for _, job := range jobs {
		if job.State == "running" {
			running[job.Runner] = append(running[job.Runner], jobLabel(job))
		}
	}
	result := []machine{{Name: "coordinator", Status: "online", Seen: "now", Running: running[""]}}
	rows, err := controller.db.Query("SELECT name, labels, slots, free_bytes, busy, seen FROM runners")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var row machine
		var free, seen int64
		var busy bool
		if err := rows.Scan(&row.Name, &row.Labels, &row.Slots, &free, &busy, &seen); err != nil {
			return nil, err
		}
		age := max(0, now.Sub(time.UnixMilli(seen)))
		row.Status, row.Seen, row.DiskFree, row.Running = "online", duration(age)+" ago", byteSize(uint64(free)), running[row.Name]
		switch {
		case age > controller.ttl():
			row.Status = "offline"
		case busy:
			row.Status = "busy"
		}
		result = append(result, row)
	}
	sort.Slice(result[1:], func(i, j int) bool { return result[i+1].Name < result[j+1].Name })
	return result, rows.Err()
}
