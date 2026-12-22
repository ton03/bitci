package bitci

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func (controller *Controller) execute(parent context.Context, task Task, output io.Writer, directory string) int {
	return controller.executeCommandWithEnvForJob(parent, 0, task.Run, task.Timeout, output, directory, task.Env)
}

func (controller *Controller) executeCommand(parent context.Context, argv []string, timeout int, output io.Writer, directory string) int {
	return controller.executeCommandWithEnvForJob(parent, 0, argv, timeout, output, directory, nil)
}

func (controller *Controller) executeCommandWithEnv(parent context.Context, argv []string, timeout int, output io.Writer, directory string, environment map[string]string) int {
	return controller.executeCommandWithEnvForJob(parent, 0, argv, timeout, output, directory, environment)
}

func (controller *Controller) executeForJob(jobID int64, parent context.Context, task Task, output io.Writer, directory string) int {
	return controller.executeCommandWithEnvForJob(parent, jobID, task.Run, task.Timeout, output, directory, task.Env)
}

func (controller *Controller) executeForJobWithRunEnvironment(jobID int64, parent context.Context, task Task, output io.Writer, directory string, runEnvironment map[string]string) int {
	return controller.executeCommandWithRunEnvironment(parent, jobID, task.Run, task.Timeout, output, directory, task.Env, runEnvironment)
}

func (controller *Controller) executeCommandForJob(parent context.Context, jobID int64, argv []string, timeout int, output io.Writer, directory string) int {
	return controller.executeCommandWithEnvForJob(parent, jobID, argv, timeout, output, directory, nil)
}

func (controller *Controller) executeCommandForJobWithRunEnvironment(parent context.Context, jobID int64, argv []string, timeout int, output io.Writer, directory string, runEnvironment map[string]string) int {
	return controller.executeCommandWithRunEnvironment(parent, jobID, argv, timeout, output, directory, nil, runEnvironment)
}

func (controller *Controller) executeCommandWithEnvForJob(parent context.Context, jobID int64, argv []string, timeout int, output io.Writer, directory string, environment map[string]string) int {
	return controller.executeCommandWithRunEnvironment(parent, jobID, argv, timeout, output, directory, environment, nil)
}

func (controller *Controller) executeCommandWithRunEnvironment(parent context.Context, jobID int64, argv []string, timeout int, output io.Writer, directory string, environment, runEnvironment map[string]string) int {
	if len(argv) == 0 || argv[0] == "" {
		fmt.Fprintln(output, "BitCI job has no configured command")
		return 127
	}
	ctx := parent
	var cancel context.CancelFunc
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(parent, time.Duration(timeout)*time.Second)
		defer cancel()
	}
	env := taskEnvironment(environment, directory)
	for name, value := range runEnvironment {
		env = setEnvironmentValue(env, name, value)
	}
	program := argv[0]
	if !strings.ContainsRune(program, filepath.Separator) {
		resolved, err := lookPath(program, env, directory)
		if err != nil {
			fmt.Fprintf(output, "BitCI could not start task: %v\n", err)
			return 127
		}
		program = resolved
	}
	command := exec.CommandContext(ctx, program, argv[1:]...)
	command.Dir = directory
	command.Env = env
	if output == io.Discard {
		// A non-file writer makes os/exec create pipes. A background descendant
		// can keep those pipes open after the task exits and block Wait.
		command.Stdout = nil
		command.Stderr = nil
	} else {
		command.Stdout = output
		command.Stderr = output
	}
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := command.Start(); err != nil {
		fmt.Fprintf(output, "BitCI could not start task: %v\n", err)
		return 127
	}
	processPath, persistProcess := controller.processGroupPath(directory)
	if persistProcess {
		if err := os.WriteFile(processPath, []byte(strconv.Itoa(command.Process.Pid)), 0o600); err != nil {
			_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
			_ = command.Wait()
			fmt.Fprintf(output, "BitCI could not record task process group: %v\n", err)
			return 127
		}
	}
	if jobID > 0 {
		result, err := controller.db.Exec("UPDATE jobs SET worker_pid = ? WHERE id = ? AND state = 'running'", command.Process.Pid, jobID)
		if err == nil {
			updated, rowsErr := result.RowsAffected()
			if rowsErr != nil {
				err = rowsErr
			} else if updated != 1 {
				err = fmt.Errorf("job %d is no longer running", jobID)
			}
		}
		if err != nil {
			_ = syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
			_ = command.Wait()
			if persistProcess {
				_ = os.Remove(processPath)
			}
			fmt.Fprintf(output, "BitCI could not record task process group: %v\n", err)
			return 127
		}
	}
	err := command.Wait()
	groupErr := syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
	if persistProcess && (groupErr == nil || errors.Is(groupErr, syscall.ESRCH)) {
		_ = os.Remove(processPath)
	}
	if groupErr != nil && !errors.Is(groupErr, syscall.ESRCH) {
		fmt.Fprintf(output, "BitCI could not stop task descendants: %v\n", groupErr)
		if err == nil {
			writeTaskExitCode(output, 127)
			return 127
		}
	}
	if jobID > 0 {
		if _, clearErr := controller.db.Exec("UPDATE jobs SET worker_pid = NULL WHERE id = ? AND worker_pid = ?", jobID, command.Process.Pid); clearErr != nil && err == nil {
			fmt.Fprintf(output, "BitCI could not clear task process group: %v\n", clearErr)
			writeTaskExitCode(output, 127)
			return 127
		}
	}
	if err == nil {
		writeTaskExitCode(output, 0)
		return 0
	}
	if exitError, ok := err.(*exec.ExitError); ok {
		code := exitError.ExitCode()
		writeTaskExitCode(output, code)
		return code
	}
	fmt.Fprintf(output, "BitCI could not start task: %v\n", err)
	writeTaskExitCode(output, 127)
	return 127
}

func writeTaskExitCode(output io.Writer, code int) {
	fmt.Fprintf(output, "\nBitCI task_exit_code=%d\n", code)
}

func (controller *Controller) processGroupPath(directory string) (string, bool) {
	if controller.stateDir == "" {
		return "", false
	}
	root := filepath.Join(controller.stateDir, "worktrees")
	relative, err := filepath.Rel(root, filepath.Clean(directory))
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return "", false
	}
	parts := strings.Split(relative, string(filepath.Separator))
	if len(parts) == 0 || !strings.HasPrefix(parts[0], "job-") {
		return "", false
	}
	if _, err := strconv.ParseInt(strings.TrimPrefix(parts[0], "job-"), 10, 64); err != nil {
		return "", false
	}
	jobRoot := filepath.Join(root, parts[0])
	info, err := os.Lstat(jobRoot)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", false
	}
	return filepath.Join(jobRoot, "bitci-process-group"), true
}

func (controller *Controller) jobRunEnvironment(job Job, directory, worktreeRoot string) map[string]string {
	if worktreeRoot == "" {
		worktreeRoot = directory
	}
	return map[string]string{
		"BITCI_JOB_ID":        strconv.FormatInt(job.ID, 10),
		"BITCI_WORKTREE":      worktreeRoot,
		"BITCI_LOG_PATH":      job.LogPath,
		"BITCI_STATE_DIR":     controller.stateDir,
		"BITCI_SUBMITTED_SHA": job.SubmittedRef,
		"BITCI_TESTED_SHA":    job.TestedSHA,
	}
}

func (controller *Controller) terminateJobProcessGroup(id int64) error {
	path := filepath.Join(controller.stateDir, "worktrees", fmt.Sprintf("job-%d", id), "bitci-process-group")
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pid < 1 {
		return fmt.Errorf("invalid recorded job process group")
	}
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("stop recorded job process group: %w", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := syscall.Kill(-pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return os.Remove(path)
		}
		if err == nil || errors.Is(err, syscall.EPERM) {
			output, psErr := exec.Command("ps", "-o", "pid=,pgid=,stat=", "-g", strconv.Itoa(pid)).Output()
			if psErr != nil || allProcessGroupEntriesZombie(output) {
				return os.Remove(path)
			}
		}
		if err != nil && !errors.Is(err, syscall.EPERM) {
			return fmt.Errorf("check recorded job process group: %w", err)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("recorded job process group %d did not stop", pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func allProcessGroupEntriesZombie(output []byte) bool {
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	if len(lines) == 1 && lines[0] == "" {
		return true
	}
	for _, line := range lines {
		fields := strings.Fields(line)
		if len(fields) < 3 || !strings.HasPrefix(fields[2], "Z") {
			return false
		}
	}
	return true
}

func taskEnvironment(overrides map[string]string, directory string) []string {
	values := map[string]string{}
	for _, value := range os.Environ() {
		name, value, ok := strings.Cut(value, "=")
		if ok && !gitExecutionEnvironment(strings.ToUpper(name)) {
			values[name] = value
		}
	}
	for name, value := range overrides {
		values[name] = value
	}
	values["PWD"] = directory
	values["OLDPWD"] = directory
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sort.Strings(names)
	environment := make([]string, 0, len(names))
	for _, name := range names {
		environment = append(environment, name+"="+values[name])
	}
	return environment
}

func setEnvironmentValue(environment []string, name, value string) []string {
	prefix := name + "="
	for index, item := range environment {
		if strings.HasPrefix(item, prefix) {
			environment[index] = prefix + value
			return environment
		}
	}
	return append(environment, prefix+value)
}
