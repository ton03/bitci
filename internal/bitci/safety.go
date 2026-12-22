package bitci

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func (controller *Controller) isCheckoutExecutable(command, checkoutRoot, worktreeRoot, workDir string, environment []string) bool {
	path := command
	relativeCheckoutPath := false
	if !filepath.IsAbs(path) {
		if strings.ContainsRune(path, filepath.Separator) {
			relativeCheckoutPath = true
			path = workDir + string(filepath.Separator) + path
			if worktreeRoot != "" && !pathWithin(worktreeRoot, path) {
				return true
			}
		} else {
			resolved, err := lookPath(command, environment, workDir)
			if err != nil {
				return false
			}
			path = resolved
			if !filepath.IsAbs(path) {
				path, err = filepath.Abs(path)
				if err != nil {
					return false
				}
			}
		}
	}
	if checkoutRoot == "" {
		checkoutRoot = controller.gitDirectory()
	}
	root := filepath.Clean(checkoutRoot)
	path = filepath.Clean(path)
	insideWorktree := worktreeRoot != "" && pathWithin(worktreeRoot, path)
	if pathWithin(root, path) && !insideWorktree {
		return true
	}
	root, err := filepath.EvalSymlinks(root)
	if err != nil {
		return false
	}
	if pathOrAncestorWithin(root, path, worktreeRoot) {
		return true
	}
	resolvedPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false
	}
	if relativeCheckoutPath && worktreeRoot != "" && !pathWithin(resolvedPathForComparison(worktreeRoot), resolvedPathForComparison(path)) {
		return true
	}
	if worktreeRoot != "" && pathWithin(worktreeRoot, path) {
		return !pathWithin(resolvedPathForComparison(worktreeRoot), resolvedPath)
	}
	return pathWithin(root, resolvedPath)
}

func (controller *Controller) hasUnsafeCheckoutCommand(argv []string, checkoutRoot, worktreeRoot, workDir string, overrides map[string]string) bool {
	if checkoutRoot == "" {
		checkoutRoot = controller.gitDirectory()
	}
	environment := taskEnvironment(overrides, workDir)
	if unsafeEvaluatorCommand(argv) || unsafeCommandEnvironment(argv, checkoutRoot) || unsafeTaskEnvironment(environment, overrides, checkoutRoot, worktreeRoot, workDir) || unsafeGitCommand(argv) {
		return true
	}
	if script, ok := interpreterScriptOperand(argv); ok && controller.isCheckoutScript(script, checkoutRoot, worktreeRoot, workDir, environment) {
		return true
	}
	for _, value := range argv {
		if containsCheckoutPath(value, checkoutRoot) || containsCheckoutPath(value, filepath.Dir(controller.configPath)) || unsafePathOperand(value, checkoutRoot, worktreeRoot, workDir) || controller.isCheckoutExecutable(value, checkoutRoot, worktreeRoot, workDir, environment) {
			return true
		}
	}
	return false
}

func (controller *Controller) hasUnsafePrepareCommand(argv []string, checkoutRoot, worktreeRoot, workDir string) bool {
	if controller.hasUnsafeCheckoutCommand(argv, checkoutRoot, worktreeRoot, workDir, nil) {
		return true
	}
	if worktreeRoot == "" || len(argv) == 0 {
		return false
	}
	return interpreterCommand(argv) || filepath.IsAbs(argv[0]) || strings.ContainsRune(argv[0], filepath.Separator)
}

func (controller *Controller) isCheckoutScript(script, checkoutRoot, worktreeRoot, workDir string, environment []string) bool {
	if !filepath.IsAbs(script) {
		script = filepath.Join(workDir, script)
		if worktreeRoot != "" && !pathWithin(worktreeRoot, script) {
			return true
		}
	}
	return controller.isCheckoutExecutable(script, checkoutRoot, worktreeRoot, workDir, environment)
}

func containsCheckoutPath(value, checkoutRoot string) bool {
	checkoutRoot = filepath.Clean(checkoutRoot)
	value = strings.ToLower(value)
	checkoutRoot = strings.ToLower(checkoutRoot)
	return strings.Contains(value, checkoutRoot+string(filepath.Separator)) || value == checkoutRoot
}

func unsafeEvaluatorCommand(argv []string) bool {
	for index, value := range argv {
		if strings.EqualFold(filepath.Base(value), "env") {
			for _, argument := range argv[index+1:] {
				if argument == "-S" || argument == "--split-string" || argument == "-C" || argument == "--chdir" || strings.HasPrefix(argument, "-C") || strings.HasPrefix(argument, "--chdir=") {
					return true
				}
			}
		}
		if !isInterpreter(value) {
			continue
		}
		for _, argument := range argv[index+1:] {
			if interpreterEvaluatorOption(argument) {
				return true
			}
		}
	}
	return false
}

func interpreterEvaluatorOption(argument string) bool {
	return argument == "-c" || argument == "-e" || argument == "--command" || argument == "--eval" ||
		(strings.HasPrefix(argument, "-c") && len(argument) > 2) ||
		(strings.HasPrefix(argument, "-e") && len(argument) > 2) ||
		strings.HasPrefix(argument, "--command=") || strings.HasPrefix(argument, "--eval=")
}

func unsafeCommandEnvironment(argv []string, checkoutRoot string) bool {
	for index, command := range argv {
		if !strings.EqualFold(filepath.Base(command), "env") {
			continue
		}
		for _, argument := range argv[index+1:] {
			name, value, ok := strings.Cut(argument, "=")
			if !ok {
				continue
			}
			upper := strings.ToUpper(name)
			if strings.HasPrefix(upper, "LD_") || strings.HasPrefix(upper, "DYLD_") || unsafeGitEnvironment(upper, value) || containsCheckoutPath(value, checkoutRoot) || pathHasParentTraversal(value) {
				return true
			}
		}
	}
	return false
}

func unsafePathOperand(value, checkoutRoot, worktreeRoot, workDir string) bool {
	if value == "" {
		return false
	}
	if strings.HasPrefix(value, "-") {
		_, optionValue, ok := strings.Cut(value, "=")
		if !ok {
			if strings.ContainsAny(value, `/\\`) {
				return true
			}
			for index := 2; index < len(value); index++ {
				if unsafePathOperand(value[index:], checkoutRoot, worktreeRoot, workDir) {
					return true
				}
			}
			return false
		}
		if optionValue == "" {
			return false
		}
		value = optionValue
	}
	if name, optionValue, ok := strings.Cut(value, "="); ok {
		name = strings.ToLower(strings.TrimLeft(name, "-"))
		switch name {
		case "if", "of", "input", "output", "file", "filename", "path", "target", "target-directory", "directory", "dir", "dest", "destination", "prefix":
			value = optionValue
		}
	}
	path := value
	relative := !filepath.IsAbs(path)
	if relative {
		path = filepath.Join(workDir, path)
	}
	if relative && !strings.ContainsRune(value, filepath.Separator) {
		if _, err := os.Lstat(path); err != nil {
			return !os.IsNotExist(err)
		}
	}
	path = filepath.Clean(path)
	insideWorktree := worktreeRoot != "" && pathWithin(worktreeRoot, path)
	if relative && worktreeRoot != "" && !insideWorktree {
		return true
	}
	if pathWithin(checkoutRoot, path) && !insideWorktree {
		return true
	}
	return insideWorktree && !pathWithin(resolvedPathForComparison(worktreeRoot), resolvedPathForComparison(path))
}

func interpreterScriptOperand(argv []string) (string, bool) {
	if !interpreterCommand(argv) {
		return "", false
	}
	start := 1
	if strings.EqualFold(filepath.Base(argv[0]), "busybox") {
		start = 2
	}
	for _, value := range argv[start:] {
		if interpreterEvaluatorOption(value) {
			return "", false
		}
		if value == "--" {
			continue
		}
		if strings.HasPrefix(value, "-") {
			continue
		}
		return value, true
	}
	return "", false
}

func isInterpreter(command string) bool {
	base := strings.ToLower(filepath.Base(command))
	for _, interpreter := range []string{"ash", "bash", "dash", "fish", "ksh", "node", "nodejs", "perl", "php", "python", "ruby", "sh", "zsh"} {
		if base == interpreter {
			return true
		}
		if strings.HasPrefix(base, interpreter) {
			suffix := strings.TrimPrefix(base, interpreter)
			if suffix != "" && strings.Trim(suffix, ".0123456789") == "" {
				return true
			}
		}
	}
	return false
}

func interpreterCommand(argv []string) bool {
	if len(argv) < 2 {
		return false
	}
	if isInterpreter(argv[0]) {
		return true
	}
	return strings.EqualFold(filepath.Base(argv[0]), "busybox") && len(argv) > 1 && isInterpreter(argv[1])
}

func unsafeTaskEnvironment(environment []string, overrides map[string]string, checkoutRoot, worktreeRoot, workDir string) bool {
	for _, item := range environment {
		name, value, ok := strings.Cut(item, "=")
		if !ok {
			continue
		}
		upper := strings.ToUpper(name)
		_, overridden := overrides[name]
		unsafeLoader := strings.HasPrefix(upper, "LD_") || strings.HasPrefix(upper, "DYLD_")
		unsafeConfiguredPath := overridden && upper != "PWD" && upper != "OLDPWD" && containsCheckoutPath(value, checkoutRoot)
		unsafePath := upper == "PATH" && unsafeTaskPath(value, checkoutRoot, worktreeRoot, workDir)
		if unsafeLoader || unsafeGitEnvironment(upper, value) || unsafeConfiguredPath || unsafePath {
			return true
		}
	}
	return false
}

func unsafeTaskPath(value, checkoutRoot, worktreeRoot, workDir string) bool {
	root := resolvedPathForComparison(checkoutRoot)
	worktree := resolvedPathForComparison(worktreeRoot)
	for _, entry := range filepath.SplitList(value) {
		path := entry
		if path == "" {
			path = workDir
		} else if !filepath.IsAbs(path) {
			path = filepath.Join(workDir, path)
		}
		path = filepath.Clean(path)
		resolved := resolvedPathForComparison(path)
		insideWorktree := worktreeRoot != "" && pathWithin(worktreeRoot, path)
		if pathWithin(checkoutRoot, path) && !insideWorktree {
			return true
		}
		if worktreeRoot != "" && insideWorktree && !pathWithin(worktree, resolved) {
			return true
		}
		if pathWithin(root, resolved) && (worktreeRoot == "" || !pathWithin(worktree, resolved)) {
			return true
		}
	}
	return false
}

func unsafeGitCommand(argv []string) bool {
	readOnly := map[string]bool{"annotate": true, "blame": true, "cat-file": true, "check-attr": true, "check-ignore": true, "check-mailmap": true, "check-ref-format": true, "count-objects": true, "describe": true, "diff": true, "diff-files": true, "diff-index": true, "diff-tree": true, "for-each-ref": true, "grep": true, "log": true, "ls-files": true, "ls-remote": true, "ls-tree": true, "merge-base": true, "name-rev": true, "rev-list": true, "rev-parse": true, "show": true, "show-ref": true, "status": true, "verify-commit": true, "verify-pack": true, "verify-tag": true, "version": true, "whatchanged": true}
	safeGlobal := map[string]bool{"--glob-pathspecs": true, "--help": true, "--icase-pathspecs": true, "--literal-pathspecs": true, "--no-optional-locks": true, "--no-pager": true, "--noglob-pathspecs": true, "--version": true, "-P": true}
	unsafeOption := map[string]bool{"--ext-diff": true, "--filters": true, "--open-files-in-pager": true, "--output": true, "--receive-pack": true, "--textconv": true, "--upload-pack": true}
	for index, value := range argv {
		if !strings.EqualFold(filepath.Base(value), "git") {
			continue
		}
		foundSubcommand := false
		for _, argument := range argv[index+1:] {
			if strings.HasPrefix(argument, "-") {
				name, _, _ := strings.Cut(argument, "=")
				if !foundSubcommand && !safeGlobal[name] {
					return true
				}
				if foundSubcommand && unsafeOption[name] {
					return true
				}
				continue
			}
			if !foundSubcommand && !readOnly[argument] {
				return true
			}
			foundSubcommand = true
		}
	}
	return false
}

func unsafeGitEnvironment(name, value string) bool {
	if !strings.HasPrefix(name, "GIT_") {
		return false
	}
	pathVariables := map[string]bool{
		"GIT_ALTERNATE_OBJECT_DIRECTORIES": true,
		"GIT_CEILING_DIRECTORIES":          true,
		"GIT_COMMON_DIR":                   true,
		"GIT_CONFIG_GLOBAL":                true,
		"GIT_CONFIG_SYSTEM":                true,
		"GIT_DIR":                          true,
		"GIT_INDEX_FILE":                   true,
		"GIT_OBJECT_DIRECTORY":             true,
		"GIT_WORK_TREE":                    true,
	}
	return pathVariables[name] || gitExecutionEnvironment(name) || filepath.IsAbs(value) || strings.ContainsAny(value, "/\\") || pathHasParentTraversal(value)
}

func gitExecutionEnvironment(name string) bool {
	switch name {
	case "GIT_ASKPASS", "GIT_CONFIG_COUNT", "GIT_CONFIG_PARAMETERS", "GIT_EDITOR", "GIT_EXTERNAL_DIFF", "GIT_PAGER", "GIT_PROXY_COMMAND", "GIT_SEQUENCE_EDITOR", "GIT_SSH", "GIT_SSH_COMMAND":
		return true
	default:
		return strings.HasPrefix(name, "GIT_CONFIG_KEY_") || strings.HasPrefix(name, "GIT_CONFIG_VALUE_")
	}
}

func pathHasParentTraversal(path string) bool {
	for _, part := range strings.FieldsFunc(path, func(r rune) bool { return r == '/' || r == '\\' }) {
		if part == ".." {
			return true
		}
	}
	return false
}

func lookPath(file string, environment []string, base string) (string, error) {
	if len(environment) == 0 {
		return exec.LookPath(file)
	}
	path := ""
	for _, value := range environment {
		if name, value, ok := strings.Cut(value, "="); ok && name == "PATH" {
			path = value
			break
		}
	}
	for _, directory := range filepath.SplitList(path) {
		if directory == "" {
			directory = base
		} else if !filepath.IsAbs(directory) {
			directory = filepath.Join(base, directory)
		}
		candidate := filepath.Join(directory, file)
		info, err := os.Stat(candidate)
		if err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return candidate, nil
		}
	}
	return "", exec.ErrNotFound
}

func pathOrAncestorWithin(root, path, worktreeRoot string) bool {
	for current := path; ; current = filepath.Dir(current) {
		if resolved, err := filepath.EvalSymlinks(current); err == nil {
			if worktreeRoot != "" && samePath(resolved, worktreeRoot) {
				return false
			}
			if pathWithin(root, resolved) && (worktreeRoot == "" || !pathWithin(resolvedPathForComparison(worktreeRoot), resolved)) {
				return true
			}
		}
		parent := filepath.Dir(current)
		if parent == current {
			return false
		}
	}
}

func pathWithin(root, path string) bool {
	relative, err := filepath.Rel(root, path)
	if err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return true
	}
	rootInfo, err := os.Stat(root)
	if err != nil {
		return false
	}
	for current := filepath.Clean(path); ; current = filepath.Dir(current) {
		if info, err := os.Stat(current); err == nil && os.SameFile(rootInfo, info) {
			return true
		}
		parent := filepath.Dir(current)
		if parent == current {
			return false
		}
	}
}
