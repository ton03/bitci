package bitci

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

func (controller *Controller) startLog(job *Job) (*os.File, error) {
	if err := controller.pruneLogs(); err != nil {
		return nil, err
	}
	job.LogPath = filepath.Join(controller.stateDir, "logs", fmt.Sprintf("job-%d.log", job.ID))
	if err := os.MkdirAll(filepath.Dir(job.LogPath), 0o700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(job.LogPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	if _, err := controller.db.Exec("UPDATE jobs SET log_path = ? WHERE id = ?", job.LogPath, job.ID); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func (controller *Controller) writeJobLogHeader(output io.Writer, job Job, task Task, maxWorkers int) error {
	resources := strings.Join(task.Resources, ",")
	diskFree := "unknown"
	if free, err := controller.diskFree(); err == nil {
		diskFree = strconv.FormatUint(free, 10)
	}
	_, err := fmt.Fprintf(output, "BitCI job id=%d task=%s submitted_ref=%s ref=%s timeout_seconds=%d max_workers=%d resources=%s disk_free_bytes=%s\n", job.ID, job.Task, job.SubmittedRef, job.Ref, task.Timeout, maxWorkers, resources, diskFree)
	return err
}

func (controller *Controller) pruneLogs() error {
	config := controller.configSnapshot()
	if config.LogRetention == 0 {
		return nil
	}
	rows, err := controller.db.Query("SELECT id, COALESCE(log_path, '') FROM jobs WHERE state IN ('passed', 'failed', 'cancelled') AND COALESCE(log_path, '') != '' ORDER BY finished_at DESC, id DESC LIMIT -1 OFFSET ?", config.LogRetention)
	if err != nil {
		return err
	}
	type logRecord struct {
		id   int64
		path string
	}
	var records []logRecord
	for rows.Next() {
		var record logRecord
		if err := rows.Scan(&record.id, &record.path); err != nil {
			rows.Close()
			return err
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, record := range records {
		if err := os.Remove(record.path); err != nil && !os.IsNotExist(err) {
			return err
		}
		if _, err := controller.db.Exec("UPDATE jobs SET log_path = NULL WHERE id = ?", record.id); err != nil {
			return err
		}
	}
	return nil
}

func (controller *Controller) TailLog(id int64, limit int) ([]string, error) {
	file, redact, err := controller.logFile(id)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return scanLog(file, limit, func(string) bool { return true }, redact)
}

func (controller *Controller) SearchLog(id int64, query string, limit int) ([]string, error) {
	if query == "" {
		return nil, fmt.Errorf("search query must not be empty")
	}
	file, redact, err := controller.logFile(id)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return scanLog(file, limit, func(line string) bool { return strings.Contains(line, query) }, redact)
}

const maxLogReadBytes = 1024 * 1024

type LogCursorOutput struct {
	Lines  []string `json:"lines"`
	Cursor int64    `json:"cursor"`
	State  string   `json:"state"`
}

// ReadLog returns capped complete lines. A terminal partial line is returned
// once. Oversized lines are skipped across bounded calls.
func (controller *Controller) ReadLog(id, cursor int64, limit int) (LogCursorOutput, error) {
	var logPath, state, configJSON string
	if err := controller.db.QueryRow("SELECT COALESCE(log_path, ''), state, COALESCE(config_json, '') FROM jobs WHERE id = ?", id).Scan(&logPath, &state, &configJSON); err != nil {
		return LogCursorOutput{}, err
	}
	output := LogCursorOutput{Lines: []string{}, Cursor: cursor, State: state}
	if cursor < 0 {
		return LogCursorOutput{}, fmt.Errorf("log cursor must not be negative")
	}
	if logPath == "" {
		return output, nil
	}
	redact, err := controller.logRedaction(configJSON)
	if err != nil {
		return LogCursorOutput{}, fmt.Errorf("load job log redaction: %w", err)
	}
	file, err := os.Open(logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return output, nil
		}
		return LogCursorOutput{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return LogCursorOutput{}, err
	}
	if cursor > info.Size() {
		return LogCursorOutput{}, fmt.Errorf("log cursor %d exceeds log size %d", cursor, info.Size())
	}
	if _, err := file.Seek(cursor, io.SeekStart); err != nil {
		return LogCursorOutput{}, err
	}
	reader := bufio.NewReader(file)
	readCursor := cursor
	skippingLine := false
	if cursor > 0 {
		var previous [1]byte
		if _, err := file.ReadAt(previous[:], cursor-1); err != nil {
			return LogCursorOutput{}, err
		}
		skippingLine = previous[0] != '\n'
	}
	limit = logLimit(limit)
	for len(output.Lines) < limit && readCursor-cursor < maxLogReadBytes {
		remaining := maxLogReadBytes - (readCursor - cursor)
		line, consumed, complete, err := readLogLine(reader, remaining)
		readCursor += consumed
		if consumed == 0 && err == io.EOF {
			break
		}
		if skippingLine {
			output.Cursor = readCursor
			if complete {
				skippingLine = false
				continue
			}
			break
		}
		if complete && consumed > remaining {
			output.Cursor = readCursor
			break
		}
		if complete {
			output.Lines = append(output.Lines, redactLogLine(strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), redact))
			output.Cursor = readCursor
		} else if len(line) > 0 && terminalJobState(state) && readCursor == info.Size() {
			if consumed <= remaining {
				output.Lines = append(output.Lines, redactLogLine(strings.TrimSuffix(line, "\r"), redact))
			}
			output.Cursor = readCursor
		}
		if !complete && !terminalJobState(state) && err == bufio.ErrBufferFull {
			output.Cursor = readCursor - consumed
			break
		}
		if err != nil {
			if err == bufio.ErrBufferFull {
				output.Cursor = readCursor
				break
			}
			if err == io.EOF {
				break
			}
			return LogCursorOutput{}, err
		}
	}
	return output, nil
}

func readLogLine(reader *bufio.Reader, maxBytes int64) (string, int64, bool, error) {
	var line []byte
	var consumed int64
	for {
		fragment, err := reader.ReadSlice('\n')
		consumed += int64(len(fragment))
		if consumed <= maxBytes {
			line = append(line, fragment...)
		}
		if err == bufio.ErrBufferFull {
			if consumed >= maxBytes {
				return string(line), consumed, false, bufio.ErrBufferFull
			}
			continue
		}
		return string(line), consumed, err == nil, err
	}
}

func terminalJobState(state string) bool {
	return state == "passed" || state == "failed" || state == "cancelled"
}

func (controller *Controller) logFile(id int64) (*os.File, []string, error) {
	var logPath, configJSON string
	if err := controller.db.QueryRow("SELECT COALESCE(log_path, ''), COALESCE(config_json, '') FROM jobs WHERE id = ?", id).Scan(&logPath, &configJSON); err != nil {
		return nil, nil, err
	}
	if logPath == "" {
		return nil, nil, fmt.Errorf("job %d has no log", id)
	}
	redact, err := controller.logRedaction(configJSON)
	if err != nil {
		return nil, nil, fmt.Errorf("load job log redaction: %w", err)
	}
	file, err := os.Open(logPath)
	if err != nil {
		return nil, nil, err
	}
	return file, redact, nil
}

func (controller *Controller) logRedaction(configJSON string) ([]string, error) {
	config, err := controller.snapshotConfig(configJSON)
	if err != nil {
		return nil, err
	}
	redact := append([]string{}, config.Redact...)
	redact = append(redact, controller.configSnapshot().Redact...)
	sort.SliceStable(redact, func(left, right int) bool { return len(redact[left]) > len(redact[right]) })
	return redact, nil
}

func scanLog(file *os.File, limit int, include func(string) bool, redact []string) ([]string, error) {
	limit = logLimit(limit)
	lines := make([]string, 0, limit)
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if !include(line) {
			continue
		}
		line = redactLogLine(line, redact)
		if len(lines) == limit {
			copy(lines, lines[1:])
			lines[len(lines)-1] = line
			continue
		}
		lines = append(lines, line)
	}
	return lines, scanner.Err()
}

func redactLogLine(line string, redact []string) string {
	for _, value := range redact {
		line = strings.ReplaceAll(line, value, "[REDACTED]")
	}
	return line
}

func logLimit(limit int) int {
	if limit < 1 {
		return 80
	}
	if limit > 80 {
		return 80
	}
	return limit
}
