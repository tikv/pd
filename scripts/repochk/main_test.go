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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestMarkdownLinkTargets(t *testing.T) {
	data := strings.Join([]string{
		"\t[start-of-document example](missing.md)",
		"[doc](../README.md#setup)",
		"    [paragraph continuation](continuation.md)",
		"[`option`](guide.md)",
		"[doc][ref]",
		"[ref]: <dir with spaces/ref.md> \"Title\"",
		"[guide]:\r\n  missing.md",
		"[^1]: This is a footnote with [a link](note.md).",
		"![diagram](asset(1).svg)",
		`\[escaped link](missing.md)`,
		`\\[literal backslash](backslash.md)`,
		"[![diagram](nested.svg)](nested.md)",
		"[multiline](\r\n  multiline.md\n)",
		"[setup\nguide](multi.md)",
		`[x](foo\_bar.md)`,
		"[x](foo\\`bar\\`.md)",
		"`[inline example](missing.md)`",
		"``[inline example](missing.md) ` ``",
		"<!-- [comment example](missing.md) -->",
		"  ````markdown",
		"[fenced example](missing.md)",
		"```",
		"[ref]: missing.md",
		"  ````",
		"~~~ md",
		"[tilde example](missing.md)",
		"~~~~",
		"[doc](final.md \"Title\")",
		"",
		"    [indented example](missing.md)",
		"",
		" \t[indented continuation](missing.md)",
		"[prose after code](after.md)",
	}, "\n")
	require.ElementsMatch(t, []string{
		"../README.md#setup", "continuation.md", "guide.md", "dir with spaces/ref.md", "note.md", "asset(1).svg",
		"backslash.md", "nested.svg", "nested.md", "multiline.md", "multi.md", "foo_bar.md", "foo`bar`.md", "final.md", "after.md", "missing.md",
	}, markdownLinkTargets(data))
}

func TestCheckFailpointResidue(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()

	const path = "sample.go"
	source := "package sample\n// _curpkg_(\"comment\")\nconst example = `_curpkg_(\"string\")`\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, path), []byte(source), 0o600))
	require.NoError(t, checkFailpointResidue(root, []string{path}))

	source += "//line other.go:100\nvar _ = _curpkg_(\"first\") + _curpkg_(\"second\")\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, path), []byte(source), 0o600))
	err = checkFailpointResidue(root, []string{path})
	require.Error(t, err)
	require.Equal(t, 2, strings.Count(err.Error(), `sample.go:5 contains rewritten failpoint code "_curpkg_"`))
}

func TestCheckRepoRoot(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, checkRepoRoot(dir))
	output, err := exec.Command("git", "-C", dir, "init", "-q").CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.ErrorContains(t, checkRepoRoot(dir), "no tracked files")
	write := func(name, content string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600))
	}
	write("metrics.go", "package sample\nimport p \""+prometheusImportPath+"\"\nvar _ = p.GaugeOpts{Namespace: \"pd\", Name: \"count\"}\n")
	write("guide.md", "[back](README.md)")
	write("README.md", "[guide](\n guide.md\n)\n[external](https://example.com)\n")
	output, err = exec.Command("git", "-C", dir, "add", ".").CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.NoError(t, checkRepoRoot(dir))

	write("README.md", "<<<<<<< HEAD\ngocheck\n[broken](\n missing.md\n)\n[invalid](%zz)\n")
	write("sample.go__failpoint_binding__.go", "package sample")
	err = checkRepoRoot(dir)
	for _, problem := range []string{"contains a merge marker", "contains obsolete guidance", "links to \"missing.md\"", "invalid Markdown link", "is a failpoint-ctl artifact"} {
		require.ErrorContains(t, err, problem)
	}
}

func TestMakeDevSinglePreBuild(t *testing.T) {
	for _, target := range []string{"dev", "dev-basic"} {
		out, err := exec.Command("make", "-C", "../..", "-n", target).CombinedOutput()
		require.NoError(t, err, "%s: %s", target, out)
		text := string(out)
		require.Equal(t, 1, strings.Count(text, "./scripts/embed-dashboard-ui.sh"), "%s dashboard generation", target)
		require.Equal(t, 1, strings.Count(text, "\neasyjson -all "), "%s easyjson generation", target)
	}
}
