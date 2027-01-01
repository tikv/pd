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
	"bufio"
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func fixtureFile(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	dir, name := filepath.Split(path)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()
	require.NoError(t, root.WriteFile(name, []byte(content), mode))
}

func fixtureCommand(t *testing.T, dir, name string, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	return string(out)
}

func fixtureWrapper(t *testing.T, root string) string {
	t.Helper()
	for _, path := range []string{"scripts/gotest.sh", "scripts/gotest/main.go"} {
		data, err := os.ReadFile(filepath.Join("../..", path))
		require.NoError(t, err)
		fixtureFile(t, filepath.Join(root, path), string(data), 0o700)
	}
	fixtureFile(t, filepath.Join(root, "go.mod"), "module example.com/fixture\n\ngo 1.27.3\n", 0o600)
	return filepath.Join(root, "scripts", "gotest.sh")
}

func TestWrapper(t *testing.T) {
	t.Setenv("GOWORK", "off")
	t.Setenv("GOENV", "off")
	t.Setenv("GOFLAGS", "")
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	fixtureCommand(t, root, "git", "init", "-q")
	wrapper := fixtureWrapper(t, root)
	const mod = "module example.com/fixture\n\ngo 1.27.3\n"
	caller := filepath.Join(root, "submodule")
	fixtureFile(t, filepath.Join(caller, "go.mod"), mod, 0o600)
	fixtureFile(t, filepath.Join(caller, "sample_test.go"), `package fixture
import ("flag"; "testing")
var _ = flag.Int("degree", 0, "")
func TestSample(t *testing.T) {
	t.Run("Inner", func(t *testing.T) { t.Run("Leaf", func(*testing.T) {}) })
}
`, 0o600)
	args := "./pkg/errs -run '^TestPRTemplate$' -count=1"
	require.Contains(t, fixtureCommand(t, "../..", "make", "-n", "gotest", "GOTEST_ARGS="+args), "./scripts/gotest.sh "+args)

	t.Setenv("GOTEST_CALLER_PWD", caller)
	require.NoError(t, run(root, []string{"-count=1", "-run", "TestSample/Inner/Leaf", "-args", "-degree", "32"}, io.Discard, io.Discard, nil))
	require.FileExists(t, filepath.Join(root, ".git", "pd-failpoint.lock"))
	for _, chdir := range [][]string{{"-C", "submodule"}, {"-C=" + caller}} {
		cmdArgs := slices.Concat(chdir, []string{".", "-v", "-run", "^TestSample$/^Inner$"})
		require.Contains(t, fixtureCommand(t, root, wrapper, cmdArgs...), "=== RUN   TestSample/Inner")
	}

	tmpFallback, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	t.Setenv("TMPDIR", tmpFallback)
	toolsBin := filepath.Join(root, ".tools", "bin")
	require.NoError(t, os.RemoveAll(toolsBin))
	fixtureFile(t, toolsBin, "not a directory", 0o600)
	require.Contains(t, fixtureCommand(t, root, wrapper, "-C", "submodule", ".", "-v", "-run", "^TestSample$/^Inner$"), "=== RUN   TestSample/Inner")
	matches, err := filepath.Glob(filepath.Join(tmpFallback, "pd-gotest-*-*-*"))
	require.NoError(t, err)
	require.Len(t, matches, 1)
}

func TestLinkedWorktreeInterrupt(t *testing.T) {
	repo, root := t.TempDir(), filepath.Join(t.TempDir(), "linked")
	fixtureCommand(t, repo, "git", "init", "-q")
	fixtureCommand(t, repo, "git", "-c", "user.name=PD", "-c", "user.email=pd@example.com", "commit", "-qm", "fixture", "--allow-empty", "--no-gpg-sign")
	fixtureCommand(t, repo, "git", "worktree", "add", "-q", "--detach", root)
	var err error
	root, err = filepath.EvalSymlinks(root)
	require.NoError(t, err)
	fixtureFile(t, filepath.Join(root, ".gitignore"), "tmpfp/\n", 0o600)

	imports := filepath.Join(root, "imports with\na newline")
	rawImports := filepath.Join(root, "raw imports")
	ignoredImports := filepath.Join(root, "tmpfp")
	quotedSrc := "package fixture\nimport \"" + "github.com/pingcap/" + "failpoint" + "\"\n"
	for _, name := range []string{"a.go", "b.go"} {
		fixtureFile(t, filepath.Join(imports, name), quotedSrc, 0o600)
	}
	fixtureFile(t, filepath.Join(rawImports, "a.go"), "package fixture\nimport `"+"github.com/pingcap/"+"failpoint"+"`\n", 0o600)
	fixtureFile(t, filepath.Join(ignoredImports, "a.go"), quotedSrc, 0o600)
	allDirs := []string{imports, rawImports, ignoredImports}
	slices.Sort(allDirs)

	wrapper := fixtureWrapper(t, root)
	lock, err := lockRewrites(root)
	require.NoError(t, err)
	require.NoError(t, lock.Close())
	t.Cleanup(func() { require.NoError(t, os.Remove(lock.Name())) })
	hostGo, err := exec.LookPath("go")
	require.NoError(t, err)
	t.Setenv("FIXTURE_HOST_GO", hostGo)
	t.Setenv("GOOS", "freebsd")
	t.Setenv("GOARCH", "arm64")
	t.Setenv("GOFLAGS", "-run=Test")
	t.Setenv("GOENV", "off")
	t.Setenv("GOWORK", filepath.Join(root, "fixture.work"))
	bin := filepath.Join(root, ".tools", "bin")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("GOTEST_CALLER_PWD", root)
	t.Setenv("FIXTURE_IMPORTS", imports)
	t.Setenv("FIXTURE_RAW_IMPORTS", rawImports)
	t.Setenv("FIXTURE_IGNORED_IMPORTS", ignoredImports)
	fixtureFile(t, filepath.Join(bin, "go"), `#!/bin/bash
if [[ $1 == build ]]; then
    [[ $GOWORK == off ]] || exit 3
    exec "$FIXTURE_HOST_GO" "$@"
fi
[[ $GOOS == freebsd && $GOARCH == arm64 && $GOFLAGS == -run=Test ]] || exit 3
[[ $GOWORK == "$PWD/fixture.work" ]] || exit 3
[[ $1 == test && -f "$FIXTURE_IMPORTS/a.go__failpoint_stash__" && -f "$FIXTURE_RAW_IMPORTS/a.go__failpoint_stash__" && -f "$FIXTURE_IGNORED_IMPORTS/a.go__failpoint_stash__" ]] || exit 4
case $FIXTURE_TEST_MODE in
pass)
    [[ -z $FIXTURE_DELETE_IGNORED ]] || rm -rf "$FIXTURE_IGNORED_IMPORTS"
    if [[ -n $FIXTURE_RENAME_TO ]]; then
        mv "$FIXTURE_RAW_IMPORTS" "$FIXTURE_RENAME_TO"
    fi
    if [[ -n $FIXTURE_SYMLINK_EXTERNAL ]]; then
        rm -rf "$FIXTURE_IGNORED_IMPORTS"
        ln -s "$FIXTURE_SYMLINK_EXTERNAL" "$FIXTURE_IGNORED_IMPORTS"
    fi
    if [[ -n $FIXTURE_UNREADABLE_DIR ]]; then
        mkdir -p "$FIXTURE_UNREADABLE_DIR"
        chmod 000 "$FIXTURE_UNREADABLE_DIR"
    fi
    printf 'ok\tfixture\t0.01s\n'; exit ;;
pipe)
    (trap '' TERM; sleep 30) &
    for i in $(seq 1 200); do
        printf '=== RUN   TestProgress_%d\n' "$i" || exit 1
    done
    exit ;;
fail) touch "$FIXTURE_OUTPUT_DIR/running"; exit 42 ;;
esac
(trap '' TERM; touch "$FIXTURE_OUTPUT_DIR/running"; exec sleep 30) &
wait
`, 0o700)
	fixtureFile(t, filepath.Join(bin, "failpoint-ctl"), `#!/bin/bash
set -e
for dir in "${@:2}"; do
    [[ -d $dir ]]
    artifact="$dir/a.go__failpoint_stash__"
    case $1 in
    enable)
        [[ $dir != "$FIXTURE_ENABLE_FAIL_DIR" ]] || exit 43
        printf '# Converting %s\n' "$dir"
        touch "$artifact"
        ;;
    disable)
        if [[ $dir == "$FIXTURE_SOFT_DISABLE_FAIL_DIR" ]]; then
            printf 'Restore error: mock soft failure on %s\n' "$dir"
            continue
        fi
        printf '# Restoring %s\n' "$dir"
        rm -f "$artifact"
        ;;
    esac
    printf '%s\0%s\0' "$1" "$dir" >> "$FIXTURE_OUTPUT_DIR/rewrites"
done
`, 0o700)

	// A mock can outlive a failed wrapper. Keep its log and launch marker local to each run.
	setupRun := func(t *testing.T, mode string) string {
		t.Helper()
		dir := t.TempDir()
		t.Setenv("FIXTURE_OUTPUT_DIR", dir)
		t.Setenv("FIXTURE_TEST_MODE", mode)
		return filepath.Join(dir, "running")
	}
	requireRestored := func(t *testing.T, enabled ...string) {
		t.Helper()
		var want strings.Builder
		for _, dir := range enabled {
			want.WriteString("enable\x00" + dir + "\x00")
		}
		for _, dir := range enabled {
			want.WriteString("disable\x00" + dir + "\x00")
		}
		for _, dir := range allDirs {
			require.NoFileExists(t, filepath.Join(dir, "a.go__failpoint_stash__"))
		}
		path := filepath.Join(os.Getenv("FIXTURE_OUTPUT_DIR"), "rewrites")
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, want.String(), string(data))
		require.NoError(t, os.Remove(path))
	}
	t.Setenv("FIXTURE_ENABLE_FAIL_DIR", "")
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		t.Run(sig.String(), func(t *testing.T) {
			running := setupRun(t, "interrupt")
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, wrapper)
			cmd.Dir = root
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			var output bytes.Buffer
			cmd.Stdout, cmd.Stderr = &output, &output
			cmd.WaitDelay = 3 * time.Second
			require.NoError(t, cmd.Start())
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			if !assert.Eventually(t, func() bool {
				_, err := os.Stat(running)
				return err == nil
			}, 5*time.Second, 10*time.Millisecond) {
				cancel()
				t.Fatalf("wrapper exited with %v: %s", <-done, output.String())
			}
			if sig == syscall.SIGINT {
				require.NoError(t, syscall.Kill(-cmd.Process.Pid, sig))
			} else {
				require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
			}
			select {
			case err := <-done:
				require.Error(t, err)
			case <-time.After(5 * time.Second):
				cancel()
				t.Fatalf("wrapper did not exit promptly after %s: %v", sig, <-done)
			}
			require.Contains(t, output.String(), "interrupted by "+sig.String())
			requireRestored(t, allDirs...)
			require.NoError(t, os.Remove(running))
		})
	}
	t.Run("broken stdout pipe", func(t *testing.T) {
		setupRun(t, "pipe")
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		rPipe, wPipe, err := os.Pipe()
		require.NoError(t, err)
		cmd := exec.CommandContext(ctx, wrapper, "./pkg/progress", "-run", "TestProgress", "-v", "-count=100")
		cmd.Dir = root
		var stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = wPipe, &stderr
		require.NoError(t, cmd.Start())
		require.NoError(t, wPipe.Close())
		scanner := bufio.NewScanner(rPipe)
		for range 2 {
			require.True(t, scanner.Scan())
			require.Contains(t, scanner.Text(), "=== RUN   TestProgress_")
		}
		require.NoError(t, rPipe.Close())
		waitDone := make(chan error, 1)
		go func() { waitDone <- cmd.Wait() }()
		select {
		case <-waitDone:
		case <-time.After(3 * time.Second):
			cancel()
			t.Fatalf("wrapper did not terminate background test group promptly: %v", <-waitDone)
		}
		requireRestored(t, allDirs...)
		setupRun(t, "pass")
		require.NoError(t, run(root, nil, io.Discard, io.Discard, nil))
		requireRestored(t, allDirs...)
	})
	t.Run("test failure", func(t *testing.T) {
		running := setupRun(t, "fail")
		require.ErrorContains(t, run(root, nil, io.Discard, io.Discard, nil), "exit status 42")
		requireRestored(t, allDirs...)
		require.NoError(t, os.Remove(running))
	})
	t.Run("partial enable failure", func(t *testing.T) {
		running := setupRun(t, "fail")
		t.Setenv("FIXTURE_ENABLE_FAIL_DIR", allDirs[1])
		require.ErrorContains(t, run(root, nil, io.Discard, io.Discard, nil), "failpoint-ctl enable: exit status 43")
		requireRestored(t, allDirs[:1]...)
		require.NoFileExists(t, running)
	})

	t.Setenv("FIXTURE_OUTPUT_DIR", root)
	t.Setenv("FIXTURE_TEST_MODE", "pass")
	require.NoError(t, run(root, nil, io.Discard, io.Discard, nil))
	requireRestored(t, allDirs...)
	for _, residueDir := range []string{imports, filepath.Join(root, "bin")} {
		binding := filepath.Join(residueDir, "__failpoint_binding__.go")
		fixtureFile(t, binding, "", 0o600)
		require.ErrorContains(t, run(root, nil, io.Discard, io.Discard, nil), "failpoint residue")
		require.NoError(t, os.Remove(binding))
	}

	t.Run("deleted failpoint directory during test", func(t *testing.T) {
		t.Setenv("FIXTURE_DELETE_IGNORED", "1")
		t.Cleanup(func() {
			t.Setenv("FIXTURE_DELETE_IGNORED", "")
			fixtureFile(t, filepath.Join(ignoredImports, "a.go"), quotedSrc, 0o600)
		})
		require.NoError(t, run(root, nil, io.Discard, io.Discard, nil))
		surviving := []string{imports, rawImports}
		slices.Sort(surviving)
		var want strings.Builder
		for _, dir := range allDirs {
			want.WriteString("enable\x00" + dir + "\x00")
		}
		for _, dir := range surviving {
			want.WriteString("disable\x00" + dir + "\x00")
			require.NoFileExists(t, filepath.Join(dir, "a.go__failpoint_stash__"))
		}
		path := filepath.Join(root, "rewrites")
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, want.String(), string(data))
		require.NoError(t, os.Remove(path))
	})

	t.Run("renamed and symlink-swapped failpoint directories", func(t *testing.T) {
		renamed := filepath.Join(root, "renamed imports")
		external, err := filepath.EvalSymlinks(t.TempDir())
		require.NoError(t, err)
		externalStash := filepath.Join(external, "a.go__failpoint_stash__")
		fixtureFile(t, externalStash, "external", 0o600)
		t.Setenv("FIXTURE_RENAME_TO", renamed)
		t.Setenv("FIXTURE_SYMLINK_EXTERNAL", external)
		t.Cleanup(func() {
			t.Setenv("FIXTURE_RENAME_TO", "")
			t.Setenv("FIXTURE_SYMLINK_EXTERNAL", "")
			_ = os.RemoveAll(renamed)
			_ = os.Remove(ignoredImports)
			fixtureFile(t, filepath.Join(rawImports, "a.go"), "package fixture\nimport `"+"github.com/pingcap/"+"failpoint"+"`\n", 0o600)
			fixtureFile(t, filepath.Join(ignoredImports, "a.go"), quotedSrc, 0o600)
		})
		require.NoError(t, run(root, nil, io.Discard, io.Discard, nil))
		require.NoFileExists(t, filepath.Join(renamed, "a.go__failpoint_stash__"))
		require.FileExists(t, externalStash)
		require.NoError(t, os.Remove(filepath.Join(root, "rewrites")))
	})

	t.Run("unreadable directory does not skip accessible restore", func(t *testing.T) {
		unreadable := filepath.Join(root, "bin", "unreadable")
		t.Setenv("FIXTURE_UNREADABLE_DIR", unreadable)
		t.Cleanup(func() {
			t.Setenv("FIXTURE_UNREADABLE_DIR", "")
			_ = os.Chmod(unreadable, 0o700)
			_ = os.RemoveAll(unreadable)
		})
		_ = run(root, nil, io.Discard, io.Discard, nil)
		requireRestored(t, allDirs...)
	})

	t.Run("soft disable failure surfaces output", func(t *testing.T) {
		t.Setenv("FIXTURE_SOFT_DISABLE_FAIL_DIR", imports)
		t.Cleanup(func() {
			t.Setenv("FIXTURE_SOFT_DISABLE_FAIL_DIR", "")
			_ = os.Remove(filepath.Join(imports, "a.go__failpoint_stash__"))
			_ = os.Remove(filepath.Join(root, "rewrites"))
		})
		err := run(root, nil, io.Discard, io.Discard, nil)
		require.ErrorContains(t, err, "failpoint residue")
		require.ErrorContains(t, err, "Restore error: mock soft failure on "+imports)
	})

	t.Run("source archive", func(t *testing.T) {
		require.NoError(t, os.Remove(filepath.Join(root, ".git")))
		for _, dir := range []string{".tools", "bin", "vendor", ".dashboard_download_cache"} {
			fixtureFile(t, filepath.Join(root, dir, "ignored.go"), quotedSrc, 0o600)
		}
		fixtureFile(t, filepath.Join(root, "docs", "ignored.txt"), quotedSrc, 0o600)
		require.NoError(t, run(root, nil, io.Discard, io.Discard, nil))
		requireRestored(t, allDirs...)
	})
}

func TestChildProcess(t *testing.T) {
	var out bytes.Buffer
	cmd := exec.Command("sh", "-c", "printf fixture; exit 3")
	cmd.Stdout = &out
	require.ErrorContains(t, runTest(cmd, nil), "exit status 3")
	require.Equal(t, "fixture", out.String())
}
