package bitci

// Keeps `bitci runner` running: a launchd agent on macOS, a systemd user unit
// on Linux (including WSL with systemd enabled). One runner service per user.

import (
	"fmt"
	"html"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

const (
	runnerLaunchdLabel = "com.bitci.runner"
	runnerSystemdUnit  = "bitci-runner.service"
)

type runnerService struct {
	argv []string
	path string
	log  string
}

// RunnerService starts, stops, or reports the managed runner.
func RunnerService(action string, options RunnerOptions) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	var file string
	switch runtime.GOOS {
	case "darwin":
		file = filepath.Join(home, "Library", "LaunchAgents", runnerLaunchdLabel+".plist")
	case "linux":
		file = filepath.Join(home, ".config", "systemd", "user", runnerSystemdUnit)
	default:
		return "", fmt.Errorf("runner service needs macOS or Linux")
	}
	domain := "gui/" + strconv.Itoa(os.Getuid())
	switch action {
	case "status":
		if runtime.GOOS == "darwin" {
			if err := exec.Command("launchctl", "print", domain+"/"+runnerLaunchdLabel).Run(); err != nil {
				return "stopped", nil
			}
			return "running", nil
		}
		output, _ := exec.Command("systemctl", "--user", "is-active", runnerSystemdUnit).Output()
		return strings.TrimSpace(string(output)), nil
	case "stop":
		if runtime.GOOS == "darwin" {
			err = serviceCommand("launchctl", "bootout", domain+"/"+runnerLaunchdLabel)
		} else {
			err = serviceCommand("systemctl", "--user", "disable", "--now", runnerSystemdUnit)
		}
		if err != nil {
			return "", err
		}
		return "stopped", os.Remove(file)
	case "start":
		service, err := newRunnerService(options)
		if err != nil {
			return "", err
		}
		if _, err := os.Stat(file); err == nil {
			return "", fmt.Errorf("runner service already installed; run runner-stop first")
		}
		content := service.systemdUnit()
		if runtime.GOOS == "darwin" {
			content = service.plist()
		}
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			return "", err
		}
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			return "", err
		}
		if runtime.GOOS == "darwin" {
			err = serviceCommand("launchctl", "bootstrap", domain, file)
		} else if err = serviceCommand("systemctl", "--user", "daemon-reload"); err == nil {
			err = serviceCommand("systemctl", "--user", "enable", "--now", runnerSystemdUnit)
		}
		if err != nil {
			_ = os.Remove(file)
			return "", err
		}
		return "started", nil
	}
	return "", fmt.Errorf("unknown runner service action %q", action)
}

func newRunnerService(options RunnerOptions) (runnerService, error) {
	if options.JoinFile == "" || options.StateDir == "" || options.Slots < 1 {
		return runnerService{}, fmt.Errorf("runner-start needs --join, --state-dir, and a positive --max-workers")
	}
	join, err := filepath.Abs(options.JoinFile)
	if err != nil {
		return runnerService{}, err
	}
	if _, err := os.Stat(join); err != nil {
		return runnerService{}, fmt.Errorf("read join file: %w", err)
	}
	state, err := filepath.Abs(options.StateDir)
	if err != nil {
		return runnerService{}, err
	}
	if err := os.MkdirAll(state, 0o700); err != nil {
		return runnerService{}, err
	}
	binary, err := os.Executable()
	if err != nil {
		return runnerService{}, err
	}
	argv := []string{binary, "runner", "--join", join, "--state-dir", state, "--max-workers", strconv.Itoa(options.Slots)}
	if options.Name != "" {
		argv = append(argv, "--name", options.Name)
	}
	if len(options.Labels) > 0 {
		argv = append(argv, "--labels", strings.Join(options.Labels, ","))
	}
	service := runnerService{argv: argv, path: os.Getenv("PATH"), log: filepath.Join(state, "runner.log")}
	for _, value := range append([]string{service.path, service.log}, argv...) {
		if strings.ContainsAny(value, "\r\n\x00") {
			return runnerService{}, fmt.Errorf("runner service values must not contain line breaks")
		}
	}
	return service, nil
}

func (service runnerService) plist() string {
	var arguments strings.Builder
	for _, value := range service.argv {
		arguments.WriteString("<string>" + html.EscapeString(value) + "</string>")
	}
	return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>Label</key><string>` + runnerLaunchdLabel + `</string>
<key>ProgramArguments</key><array>` + arguments.String() + `</array>
<key>EnvironmentVariables</key><dict><key>PATH</key><string>` + html.EscapeString(service.path) + `</string></dict>
<key>RunAtLoad</key><true/>
<key>KeepAlive</key><true/>
<key>ExitTimeOut</key><integer>60</integer>
<key>StandardOutPath</key><string>` + html.EscapeString(service.log) + `</string>
<key>StandardErrorPath</key><string>` + html.EscapeString(service.log) + `</string>
</dict></plist>
`
}

func (service runnerService) systemdUnit() string {
	// systemd expands % everywhere and $ in command lines.
	quote := func(value string) string {
		return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`).Replace(value) + `"`
	}
	arguments := make([]string, len(service.argv))
	for index, value := range service.argv {
		arguments[index] = quote(strings.ReplaceAll(value, "$", "$$"))
	}
	return `[Unit]
Description=BitCI runner

[Service]
Environment=` + quote("PATH="+service.path) + `
ExecStart=` + strings.Join(arguments, " ") + `
Restart=always
RestartSec=5
KillMode=mixed
TimeoutStopSec=60

[Install]
WantedBy=default.target
`
}

func serviceCommand(name string, args ...string) error {
	output, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %s: %w", name, args[0], strings.TrimSpace(string(output)), err)
	}
	return nil
}
