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

func TestRunFilters(t *testing.T) {
	require.Equal(t, [][]string{{`^Test(A/B|C)$`, `[[:alpha:]/|]`}, {`\/`, `\|`}},
		splitRegexp(`^Test(A/B|C)$/[[:alpha:]/|]|\//\|`))
	tokens, err := splitGOFLAGS("  '-run=Test A' \"-tags=one two\"\t-json ")
	require.NoError(t, err)
	require.Equal(t, []string{"-run=Test A", "-tags=one two", "-json"}, tokens)
	_, err = parseFilter("'-run=Test", nil)
	require.ErrorContains(t, err, "unterminated")

	filter, err := parseFilter("-run=^Missing$", []string{"-count", "1", "--test.run",
		`^TestA$/^[[:alpha:]]+$/^\p{Greek}+$|^TestB$`, "-args", "-degree", "32", "-run", "ignored"})
	require.NoError(t, err)
	require.True(t, filter.addVerbose)
	require.False(t, filter.matched("=== RUN   TestA\n=== RUN   TestA/Latin/123\n"))
	require.True(t, filter.matched("\x16=== RUN   TestA/Latin/Ελληνικά\n"))
	require.True(t, filter.matched("=== RUN   TestB\n"))
	_, err = parseFilter("", []string{"-run", "["})
	require.ErrorContains(t, err, "invalid -run pattern")
	for _, flag := range []string{"-test.run=x", "--test.list", "-test.bench=.", "-test.fuzz"} {
		_, err := parseFilter("", []string{"--args", "-degree", "32", flag})
		require.ErrorContains(t, err, "before -args")
	}
	for _, args := range [][]string{{"-v=false"}, {"-args", "-test.v=false"}} {
		_, err := parseFilter("-run=TestA/Sub", args)
		require.ErrorContains(t, err, "cannot use -v=false")
		_, err = parseFilter("-run=TestA", append([]string{"-json"}, args...))
		require.ErrorContains(t, err, "cannot use -v=false")
	}
	for _, args := range [][]string{{"-c"}, {"-list", "."}, {"-bench=."}, {"-fuzz=."}} {
		f, err := parseFilter("-run=TestA", args)
		require.NoError(t, err)
		require.Empty(t, f.branches)
	}
	f, err := parseFilter("", []string{"--", "-run", "ignored"})
	require.NoError(t, err)
	require.Empty(t, f.branches)
}

func TestPackageOutput(t *testing.T) {
	for _, tt := range []struct {
		flags, miss, hit string
	}{
		{"", "testing: warning: no tests to run\nok  \ta\t0.1s [no tests to run]\n", "ok  \tb\t0.1s\n"},
		{"", "? \ta\t[no test files]\n", "ok  \tb\t0.1s\n"},
		{"-json", `{"Action":"run","Package":"a","Test":"Other"}` + "\n", `{"Action":"run","Package":"b","Test":"TestB"}`},
	} {
		f, err := parseFilter(tt.flags, []string{"-run=^TestB$"})
		require.NoError(t, err)
		require.False(t, f.matched(tt.miss))
		require.True(t, f.matched(tt.miss+tt.hit))
	}
	f, err := parseFilter("-json -run=^TestB$", nil)
	require.NoError(t, err)
	miss := `{"Action":"output","Package":"a","Output":"ok\ta\t0.01s [no tests to run]\n"}
{"Action":"pass","Package":"a"}
{"Action":"output","Package":"b","Output":"?\tb\tcoverage: [no statements]\n"}
{"Action":"pass","Package":"b"}
{"Action":"output","Package":"d","Output":"testing: warning: no tests to run\n"}
{"Action":"output","Package":"d","Output":"ok\td\t0.01s\n"}
{"Action":"pass","Package":"d"}
`
	require.False(t, f.matched(miss+`{"Action":"output","Package":"c","Output":"ok\tc\t0.01s\n"}
{"Action":"pass","Package":"c"}`))
}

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
	for _, path := range []string{"scripts/gotest.sh", "scripts/gotest/main.go", "scripts/gotest/filter.go"} {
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
	root := t.TempDir()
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
	require.NoError(t, run(root, []string{"-count=1", "-run", "TestSample/Inner/Leaf", "-args", "-degree", "32"}, io.Discard, nil))
	require.ErrorContains(t, run(root, []string{"-run", "TestSample/Inner/Missing"}, io.Discard, nil), "matched 0 tests")
	require.ErrorContains(t, run(root, []string{"-run", "^Missing$"}, io.Discard, nil), "matched 0 tests")
	require.FileExists(t, filepath.Join(root, ".git", "pd-failpoint.lock"))
	for _, chdir := range [][]string{{"-C", "submodule"}, {"--C=" + caller}} {
		args := slices.Concat(chdir, []string{".", "-run", "^TestSample$/^Inner$"})
		require.Contains(t, fixtureCommand(t, root, wrapper, args...), "=== RUN   TestSample/Inner")
	}
	fixtureFile(t, filepath.Join(caller, "empty", "empty.go"), "package empty\nfunc unused() {}\n", 0o600)
	work := filepath.Join(root, "fixture.work")
	fixtureFile(t, work, "go 1.27.3\n\nuse ./submodule\n", 0o600)
	t.Setenv("GOWORK", work)
	var covered bytes.Buffer
	require.ErrorContains(t, run(root, []string{"-json", "-cover", "-run=TestSample", "./empty"}, &covered, nil), "matched 0 tests")
	require.Contains(t, covered.String(), `"Action":"pass","Package":"example.com/fixture/empty"`)
	t.Setenv("GOENV", filepath.Join(root, "go.env"))
	fixtureCommand(t, caller, "go", "env", "-w", "GOFLAGS='-run=^Missing$' -json")
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, wrapper, ".")
	cmd.Dir = caller
	out, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(out), "matched 0 tests")
	require.Contains(t, fixtureCommand(t, caller, wrapper, ".", "-run", "^TestSample$/^Inner$"), `"Test":"TestSample/Inner"`)
	require.Contains(t, fixtureCommand(t, caller, wrapper, ".", "-json=false", "-run", "^TestSample$", "-args", "-test.v=true"), "=== RUN")
	t.Setenv("GOFLAGS", "-v=false")
	require.Contains(t, fixtureCommand(t, caller, wrapper, ".", "-json", "-run", "^TestSample$"), `"Action":"run"`)
}

func TestLinkedWorktreeInterrupt(t *testing.T) {
	for _, target := range []string{"dev", "dev-basic"} {
		out := fixtureCommand(t, "../..", "make", "-n", target)
		require.Equal(t, 1, strings.Count(out, "./scripts/embed-dashboard-ui.sh"), "%s dashboard generation", target)
		require.Equal(t, 1, strings.Count(out, "\neasyjson -all "), "%s easyjson generation", target)
	}

	repo, root := t.TempDir(), filepath.Join(t.TempDir(), "linked")
	fixtureCommand(t, repo, "git", "init", "-q")
	fixtureCommand(t, repo, "git", "-c", "user.name=PD", "-c", "user.email=pd@example.com", "commit", "-qm", "fixture", "--allow-empty", "--no-gpg-sign")
	fixtureCommand(t, repo, "git", "worktree", "add", "-q", "--detach", root)
	// Multiple files and whitespace in the path exercise NUL parsing and deduplication.
	imports := filepath.Join(root, "imports with\na newline")
	rawImports := filepath.Join(root, "raw imports")
	const quotedImport = "package fixture\nimport \"github.com/pingcap/" + "failpoint\"\n"
	for _, name := range []string{"a.go", "b.go"} {
		fixtureFile(t, filepath.Join(imports, name), quotedImport, 0o600)
	}
	fixtureFile(t, filepath.Join(rawImports, "a.go"), "package fixture\nimport `github.com/pingcap/"+"failpoint`\n", 0o600)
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
	fixtureFile(t, filepath.Join(bin, "go"), `#!/bin/bash
if [[ $1 == build ]]; then
    [[ $GOWORK == off ]] || exit 3
    exec "$FIXTURE_HOST_GO" "$@"
fi
[[ $GOOS == freebsd && $GOARCH == arm64 && $GOFLAGS == -run=Test ]] || exit 3
[[ $GOWORK == "$PWD/fixture.work" ]] || exit 3
if [[ $1 == env ]]; then echo '{"GOFLAGS":"-run=Test"}'; exit; fi
[[ $1 == test && -f "$FIXTURE_IMPORTS/a.go__failpoint_stash__" && -f "$FIXTURE_RAW_IMPORTS/a.go__failpoint_stash__" ]] || exit 4
case $FIXTURE_TEST_MODE in
pass) printf 'ok\tfixture\t0.01s\n'; exit ;;
fail) touch running; exit 42 ;;
esac
(trap '' TERM; touch running; exec sleep 30) &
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
        touch "$artifact"
        ;;
    disable) rm -f "$artifact" ;;
    esac
    printf '%s\0%s\0' "$1" "$dir" >> rewrites
done
`, 0o700)

	running := filepath.Join(root, "running")
	requireRestored := func(t *testing.T, enabled ...string) {
		t.Helper()
		var want strings.Builder
		for _, dir := range enabled {
			want.WriteString("enable\x00" + dir + "\x00")
		}
		for _, dir := range []string{imports, rawImports} {
			want.WriteString("disable\x00" + dir + "\x00")
			require.NoFileExists(t, filepath.Join(dir, "a.go__failpoint_stash__"))
		}
		path := filepath.Join(root, "rewrites")
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, want.String(), string(data))
		require.NoError(t, os.Remove(path))
	}
	t.Setenv("FIXTURE_TEST_MODE", "interrupt")
	t.Setenv("FIXTURE_ENABLE_FAIL_DIR", "")
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		t.Run(sig.String(), func(t *testing.T) {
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
			requireRestored(t, imports, rawImports)
			require.NoError(t, os.Remove(running))
		})
	}
	t.Run("test failure", func(t *testing.T) {
		t.Setenv("FIXTURE_TEST_MODE", "fail")
		require.ErrorContains(t, run(root, nil, io.Discard, nil), "exit status 42")
		requireRestored(t, imports, rawImports)
		require.NoError(t, os.Remove(running))
	})
	t.Run("partial enable failure", func(t *testing.T) {
		t.Setenv("FIXTURE_TEST_MODE", "fail")
		t.Setenv("FIXTURE_ENABLE_FAIL_DIR", rawImports)
		require.ErrorContains(t, run(root, nil, io.Discard, nil), "failpoint-ctl enable: exit status 43")
		requireRestored(t, imports)
		require.NoFileExists(t, running)
	})

	t.Setenv("FIXTURE_TEST_MODE", "pass")
	require.NoError(t, run(root, nil, io.Discard, nil))
	requireRestored(t, imports, rawImports)
	binding := filepath.Join(imports, "__failpoint_binding__.go")
	fixtureFile(t, binding, "", 0o600)
	require.ErrorContains(t, run(root, nil, io.Discard, nil), "failpoint residue")
	require.NoError(t, os.Remove(binding))

	t.Run("source archive", func(t *testing.T) {
		require.NoError(t, os.Remove(filepath.Join(root, ".git")))
		for _, dir := range []string{".tools", "bin", "vendor", ".dashboard_download_cache"} {
			fixtureFile(t, filepath.Join(root, dir, "ignored.go"), quotedImport, 0o600)
		}
		fixtureFile(t, filepath.Join(root, "docs", "ignored.txt"), quotedImport, 0o600)
		require.NoError(t, run(root, nil, io.Discard, nil))
		requireRestored(t, imports, rawImports)
	})
}

func TestChildProcess(t *testing.T) {
	var out bytes.Buffer
	cmd := exec.Command("sh", "-c", "printf fixture; exit 3")
	cmd.Stdout = &out
	require.ErrorContains(t, runTest(cmd, nil), "exit status 3")
	require.Equal(t, "fixture", out.String())
}
