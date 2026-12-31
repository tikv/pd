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
	// Ignore SIGPIPE so a closed downstream pipe (e.g. `make gotest ... | head -n 2`)
	// never terminates the runner before deferred failpoint restoration finishes.
	signal.Ignore(syscall.SIGPIPE)
	signals := make(chan os.Signal, 1)
	if err := run(".", os.Args[1:], os.Stdout, os.Stderr, signals); err != nil {
		if errors.Is(err, errMissingFailpoint) {
			fmt.Fprintln(os.Stderr, "ERROR: failpoint-ctl is required. Run make install-test-tools.")
		} else {
			fmt.Fprintln(os.Stderr, err)
		}
		os.Exit(1)
	}
}

func run(root string, args []string, stdout, stderr io.Writer, signals chan os.Signal) (err error) {
	root, err = filepath.Abs(root)
	if err != nil {
		return err
	}
	if real, evalErr := filepath.EvalSymlinks(root); evalErr == nil {
		root = real
	}
	caller := cmp.Or(os.Getenv("GOTEST_CALLER_PWD"), root)

	lock, err := lockRewrites(root)
	if err != nil {
		return err
	}
	defer lock.Close() // Closing the descriptor releases the flock.
	if signals != nil {
		signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP, syscall.SIGQUIT)
		defer func() {
			signal.Stop(signals)
			select {
			case sig := <-signals:
				err = errors.Join(err, interrupted(sig))
			default:
			}
		}()
	}
	var disableLogs []string
	if err := checkResidue(root, ""); err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, checkResidue(root, strings.TrimSpace(strings.Join(disableLogs, "\n"))))
	}()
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
		runCtl := func(action string, args ...string) (string, error) {
			cmd := exec.Command("failpoint-ctl", action)
			cmd.Args = append(cmd.Args, args...)
			cmd.Dir = root
			var out bytes.Buffer
			cmd.Stdout, cmd.Stderr = &out, &out
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			runErr := cmd.Run()
			msg := strings.TrimSpace(out.String())
			if runErr != nil {
				if msg != "" {
					return msg, fmt.Errorf("failpoint-ctl %s: %w: %s", action, runErr, msg)
				}
				return "", fmt.Errorf("failpoint-ctl %s: %w", action, runErr)
			}
			return msg, nil
		}
		rewrite := func(action string) error {
			if action != "disable" {
				_, ctlErr := runCtl(action, dirs...)
				return ctlErr
			}
			targets, _, scanErr := scanResidue(root)
			if scanErr != nil {
				for _, d := range dirs {
					if real, lErr := filepath.EvalSymlinks(d); lErr == nil && real == d {
						if info, sErr := os.Lstat(d); sErr == nil && info.IsDir() && !slices.Contains(targets, d) {
							targets = append(targets, d)
						}
					}
				}
				slices.Sort(targets)
			}
			if len(targets) == 0 {
				return scanErr
			}
			out, ctlErr := runCtl("disable", targets...)
			if ctlErr == nil {
				if out != "" {
					disableLogs = append(disableLogs, out)
				}
				return scanErr
			}
			disableErrs := []error{scanErr}
			remaining, _, remErr := scanResidue(root)
			if remErr != nil {
				disableErrs = append(disableErrs, remErr)
				remaining = targets
			}
			if len(remaining) == 0 {
				return errors.Join(append(disableErrs, ctlErr)...)
			}
			for _, d := range remaining {
				if dOut, dErr := runCtl("disable", d); dErr != nil {
					disableErrs = append(disableErrs, dErr)
				} else if dOut != "" {
					disableLogs = append(disableLogs, dOut)
				}
			}
			return errors.Join(disableErrs...)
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
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout, stderr
	return runTest(cmd, signals)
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
	group := -cmd.Process.Pid
	stopGroup := func(wait time.Duration) {
		if syscall.Kill(group, syscall.SIGTERM) != nil {
			return
		}
		deadline := time.Now().Add(wait)
		for syscall.Kill(group, 0) == nil && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		_ = syscall.Kill(group, syscall.SIGKILL)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		stopGroup(200 * time.Millisecond)
		select {
		case sig := <-signals:
			return interrupted(sig)
		default:
			return err
		}
	case sig := <-signals:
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
		if err != nil {
			if path != root && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if path == root {
			return nil
		}
		name := entry.Name()
		if entry.IsDir() && (name == ".git" || name == ".tools" || name == "bin" || name == "vendor" || strings.HasPrefix(name, ".dashboard")) {
			return fs.SkipDir
		}
		return visit(path, entry)
	})
}

func scanResidue(root string) (dirs []string, first string, walkErr error) {
	seen := make(map[string]struct{})
	_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if path == root || !errors.Is(err, fs.ErrNotExist) {
				walkErr = errors.Join(walkErr, err)
			}
			return nil
		}
		if path == root {
			return nil
		}
		name := entry.Name()
		if entry.IsDir() && name == ".git" {
			return fs.SkipDir
		}
		if strings.Contains(name, "__failpoint_stash__") || strings.Contains(name, "__failpoint_binding__") {
			if first == "" {
				first = path
			}
			if entry.Type().IsRegular() {
				seen[filepath.Dir(path)] = struct{}{}
			}
		}
		return nil
	})
	return slices.Sorted(maps.Keys(seen)), first, walkErr
}

func checkResidue(root, detail string) error {
	_, first, err := scanResidue(root)
	if first != "" {
		if detail != "" {
			return fmt.Errorf("ERROR: failpoint residue at %s: %s", first, detail)
		}
		return fmt.Errorf("ERROR: failpoint residue at %s", first)
	}
	return err
}
