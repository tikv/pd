// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

var errMissingFailpoint = errors.New("failpoint-ctl is required")

func main() {
	signals := make(chan os.Signal, 1)
	if err := run(".", os.Args[1:], os.Stdout, signals); err != nil {
		if errors.Is(err, errMissingFailpoint) {
			fmt.Fprintln(os.Stderr, "ERROR: failpoint-ctl is required. Run make install-test-tools.")
		} else {
			fmt.Fprintln(os.Stderr, err)
		}
		os.Exit(1)
	}
}

func run(root string, args []string, stdout io.Writer, signals chan os.Signal) (err error) {
	root, err = filepath.Abs(root)
	if err != nil {
		return err
	}
	caller := cmp.Or(os.Getenv("GOTEST_CALLER_PWD"), root)
	queryDir, firstFlag := caller, 0
	if len(args) > 0 {
		switch flag, dir, inline := strings.Cut(args[0], "="); flag {
		case "-C", "--C":
			switch {
			case inline:
				firstFlag = 1
			case len(args) > 1:
				dir, firstFlag = args[1], 2
			}
			if filepath.IsAbs(dir) {
				queryDir = dir
			} else {
				queryDir = filepath.Join(caller, dir)
			}
		}
	}
	query := exec.Command("go", "env", "-json", "GOFLAGS")
	query.Dir = queryDir
	query.Stderr = os.Stderr
	data, err := query.Output()
	if err != nil {
		return fmt.Errorf("go env GOFLAGS: %w", err)
	}
	var config struct{ GOFLAGS string }
	if err := json.Unmarshal(data, &config); err != nil {
		return err
	}
	filter, err := parseFilter(config.GOFLAGS, args[firstFlag:])
	if err != nil {
		return err
	}
	if filter.addVerbose {
		args = slices.Concat(args[:firstFlag], []string{"-v"}, args[firstFlag:])
	}

	lock, err := lockRewrites(root)
	if err != nil {
		return err
	}
	defer lock.Close() // Closing the descriptor releases the flock.
	if signals != nil {
		signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGQUIT)
		defer signal.Stop(signals)
	}
	if err := checkResidue(root); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, checkResidue(root)) }()
	select {
	case sig := <-signals:
		return interrupted(sig)
	default:
	}

	dirs, err := failpointDirs(root)
	if err != nil {
		return err
	}
	if len(dirs) != 0 {
		if _, err := exec.LookPath("failpoint-ctl"); err != nil {
			return errMissingFailpoint
		}
		rewrite := func(action string) error {
			cmd := exec.Command("failpoint-ctl", action)
			cmd.Args = append(cmd.Args, dirs...)
			cmd.Dir = root
			cmd.Stdout, cmd.Stderr = stdout, os.Stderr
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			if err := cmd.Run(); err != nil {
				return fmt.Errorf("failpoint-ctl %s: %w", action, err)
			}
			return nil
		}
		defer func() { err = errors.Join(err, rewrite("disable")) }()
		// Let the rewriter finish before restoring its files, even after a signal.
		if err := rewrite("enable"); err != nil {
			return err
		}
	}

	cmd := exec.Command("go", "test")
	cmd.Args = append(cmd.Args, args...)
	cmd.Dir = caller
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout, stdout
	var output bytes.Buffer
	if len(filter.branches) != 0 {
		writer := io.MultiWriter(stdout, &output)
		cmd.Stdout, cmd.Stderr = writer, writer
	}
	if err := runTest(cmd, signals); err != nil {
		return err
	}
	if len(filter.branches) != 0 && !filter.matched(output.String()) {
		return errors.New("ERROR: -run pattern matched 0 tests")
	}
	return nil
}

func interrupted(sig os.Signal) error {
	return fmt.Errorf("interrupted by %s", sig)
}

func runTest(cmd *exec.Cmd, signals <-chan os.Signal) error {
	select {
	case sig := <-signals:
		return interrupted(sig)
	default:
	}
	const grace = 2 * time.Second
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = grace
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		select {
		case sig := <-signals:
			return interrupted(sig)
		default:
			return err
		}
	case sig := <-signals:
		group := -cmd.Process.Pid
		_ = syscall.Kill(group, syscall.SIGTERM)
		select {
		case <-done:
			_ = syscall.Kill(group, syscall.SIGKILL)
		case <-time.After(grace):
			_ = syscall.Kill(group, syscall.SIGKILL)
			<-done
		}
		return interrupted(sig)
	}
}

func lockRewrites(root string) (*os.File, error) {
	path := filepath.Join(root, ".git", "pd-failpoint.lock")
	if info, err := os.Stat(filepath.Dir(path)); err != nil || !info.IsDir() {
		var st syscall.Stat_t
		if err := syscall.Stat(root, &st); err != nil {
			return nil, err
		}
		key := sha256.Sum256(fmt.Appendf(nil, "%d:%d", st.Dev, st.Ino))
		path = fmt.Sprintf("/tmp/pd-failpoint-%x.lock", key[:8])
	}
	lock, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		lock.Close()
		return nil, err
	}
	return lock, nil
}

func failpointDirs(root string) ([]string, error) {
	const failpoint = "github.com/pingcap/" + "failpoint"
	quoted, raw := strconv.Quote(failpoint), "`"+failpoint+"`"
	if _, err := os.Stat(filepath.Join(root, ".git")); errors.Is(err, fs.ErrNotExist) {
		return walkFailpointDirs(root, quoted, raw)
	} else if err != nil {
		return nil, err
	}
	cmd := exec.Command("git", "-C", root, "grep", "--untracked", "-lz", "-F",
		"-e", quoted, "-e", raw, "--", "*.go")
	cmd.Stderr = os.Stderr
	data, err := cmd.Output()
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 1 {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var dirs []string
	for path := range strings.SplitSeq(string(data), "\x00") {
		if path != "" {
			dirs = append(dirs, filepath.Join(root, filepath.Dir(path)))
		}
	}
	slices.Sort(dirs)
	return slices.Compact(dirs), nil
}

func walkFailpointDirs(root, quoted, raw string) ([]string, error) {
	dirs := make(map[string]struct{})
	err := walkSourceTree(root, func(path string, entry fs.DirEntry) error {
		if !entry.Type().IsRegular() || filepath.Ext(path) != ".go" {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(data, []byte(quoted)) || bytes.Contains(data, []byte(raw)) {
			dirs[filepath.Dir(path)] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(dirs)), nil
}

func walkSourceTree(root string, visit func(string, fs.DirEntry) error) error {
	return filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || path == root {
			return err
		}
		name := entry.Name()
		if entry.IsDir() && (name == ".git" || name == ".tools" || name == "bin" || name == "vendor" || strings.HasPrefix(name, ".dashboard")) {
			return fs.SkipDir
		}
		return visit(path, entry)
	})
}

func checkResidue(root string) error {
	return walkSourceTree(root, func(path string, entry fs.DirEntry) error {
		name := entry.Name()
		if strings.Contains(name, "__failpoint_stash__") || strings.Contains(name, "__failpoint_binding__") {
			return fmt.Errorf("ERROR: failpoint residue at %s", path)
		}
		return nil
	})
}
