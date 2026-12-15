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
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

type runFilter struct {
	branches      [][]*regexp.Regexp
	json, verbose bool
	addVerbose    bool
}

// splitGOFLAGS follows cmd/internal/quoted: quotes only group whole fields.
func splitGOFLAGS(s string) ([]string, error) {
	const space = " \t\r\n"
	var fields []string
	for s = strings.TrimLeft(s, space); s != ""; s = strings.TrimLeft(s, space) {
		if s[0] == '"' || s[0] == '\'' {
			end := strings.IndexByte(s[1:], s[0])
			if end < 0 {
				return nil, fmt.Errorf("unterminated quote in GOFLAGS: %s", s)
			}
			fields, s = append(fields, s[1:end+1]), s[end+2:]
		} else if end := strings.IndexAny(s, space); end >= 0 {
			fields, s = append(fields, s[:end]), s[end:]
		} else {
			return append(fields, s), nil
		}
	}
	return fields, nil
}

func parseFilter(defaults string, args []string) (runFilter, error) {
	var filter runFilter
	tokens, err := splitGOFLAGS(defaults)
	if err != nil {
		return filter, err
	}
	flags := make(map[string]string)
	for _, token := range tokens {
		name, value, hasValue := goFlag(token)
		if name != "" {
			if !hasValue {
				value = "true"
			}
			flags[name] = value
		}
	}
	var explicitV, binaryV string
scan:
	for len(args) > 0 {
		arg := args[0]
		args = args[1:]
		switch arg {
		case "--":
			break scan
		case "-args", "--args":
			for _, token := range args {
				if !strings.HasPrefix(token, "-test.") && !strings.HasPrefix(token, "--test.") {
					continue
				}
				name, value, hasValue := goFlag(token)
				switch name {
				case "run", "list", "bench", "fuzz":
					return filter, errors.New("ERROR: pass -run/-list/-bench/-fuzz to go test before -args")
				case "v":
					binaryV = "true"
					if hasValue {
						binaryV = value
					}
				}
			}
			break scan
		}
		name, value, hasValue := goFlag(arg)
		if name == "" {
			continue
		}
		if !hasValue {
			switch name {
			case "run", "list", "bench", "fuzz", "skip", "count", "timeout", "tags", "p", "parallel",
				"o", "exec", "vet", "shuffle", "cpu", "gcflags", "ldflags", "asmflags", "gccgoflags",
				"buildmode", "compiler", "mod", "modfile", "overlay", "pkgdir", "toolexec", "covermode",
				"coverpkg", "coverprofile", "cpuprofile", "memprofile", "memprofilerate", "blockprofile",
				"blockprofilerate", "mutexprofile", "mutexprofilefraction", "trace", "outputdir",
				"benchtime", "fuzztime", "fuzzminimizetime", "installsuffix", "pgo":
				if len(args) == 0 {
					return filter, nil // Let go test diagnose the missing value.
				}
				value = args[0]
				args = args[1:]
			default:
				value = "true"
			}
		}
		flags[name] = value
		if name == "v" {
			explicitV = value
		}
	}
	pattern, hasRun := flags["run"]
	if !hasRun || enabled(flags["c"]) || flags["list"] != "" || flags["bench"] != "" || flags["fuzz"] != "" {
		return filter, nil
	}

	filter.json = enabled(flags["json"])
	// cmd/go injects test2json in place of GOFLAGS verbosity, before explicit arguments.
	if filter.json && explicitV == "" {
		flags["v"] = "test2json"
	}
	v := flags["v"]
	if binaryV != "" {
		v = binaryV
	}
	subtests := false
	for _, branch := range splitRegexp(pattern) {
		subtests = subtests || len(branch) > 1
		var compiled []*regexp.Regexp
		for _, segment := range branch {
			re, err := regexp.Compile(rewritePattern(segment))
			if err != nil {
				return filter, fmt.Errorf("invalid -run pattern: %w", err)
			}
			compiled = append(compiled, re)
		}
		filter.branches = append(filter.branches, compiled)
	}
	if (subtests || filter.json) && (disabled(flags["v"]) || disabled(binaryV)) {
		return filter, errors.New("ERROR: -run with subtests or -json cannot use -v=false")
	}
	// In package-list mode cmd/go suppresses the binary output unless its own -v is on.
	filter.addVerbose = !filter.json && flags["v"] == "" && (subtests || enabled(binaryV))
	filter.verbose = filter.addVerbose || enabled(v) && (filter.json || enabled(flags["v"]))
	return filter, nil
}

func goFlag(arg string) (name, value string, hasValue bool) {
	if !strings.HasPrefix(arg, "-") {
		return "", "", false
	}
	name, value, hasValue = strings.Cut(strings.TrimPrefix(arg[1:], "-"), "=")
	return strings.TrimPrefix(name, "test."), value, hasValue
}

func disabled(value string) bool {
	on, err := strconv.ParseBool(value)
	return err == nil && !on
}

func enabled(value string) bool {
	on, _ := strconv.ParseBool(value)
	return on || value == "test2json"
}

// splitRegexp uses the same separators and nesting rules as testing.splitRegexp.
func splitRegexp(pattern string) [][]string {
	var branches [][]string
	var branch []string
	start, classes, groups := 0, 0, 0
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '\\':
			i++
		case '[':
			classes++
		case ']':
			classes = max(0, classes-1)
		case '(':
			if classes == 0 {
				groups++
			}
		case ')':
			if classes == 0 {
				groups--
			}
		case '/', '|':
			if classes == 0 && groups == 0 {
				branch = append(branch, pattern[start:i])
				start = i + 1
				if pattern[i] == '|' {
					branches = append(branches, branch)
					branch = nil
				}
			}
		}
	}
	return append(branches, append(branch, pattern[start:]))
}

func rewritePattern(segment string) string {
	// testing rewrites literal whitespace in both test names and match patterns.
	return strings.Map(func(r rune) rune {
		if strings.ContainsRune("\t\n\v\f\r \u0085\u00a0\u1680\u2028\u2029\u202f\u205f\u3000", r) || r >= 0x2000 && r <= 0x200a {
			return '_'
		}
		return r
	}, segment)
}

func (f runFilter) matchesName(name string) bool {
	parts := strings.Split(name, "/")
branches:
	for _, branch := range f.branches {
		if len(parts) >= len(branch) {
			for i, re := range branch {
				if !re.MatchString(parts[i]) {
					continue branches
				}
			}
			return true
		}
	}
	return false
}

const noTestsWarning = "testing: warning: no tests to run"
const noTestsSuffix = "[no tests to run]"

var runLine = regexp.MustCompile(`^\x16?=== RUN\s+(\S+)`)
var okLine = regexp.MustCompile(`^ok[\t ]`)

func (f runFilter) matched(output string) bool {
	if f.json {
		return f.matchedJSON(output)
	}
	warned := false
	for line := range strings.SplitSeq(output, "\n") {
		line = strings.TrimRight(line, "\r\t ")
		switch {
		case f.verbose:
			if match := runLine.FindStringSubmatch(line); match != nil && f.matchesName(match[1]) {
				return true
			}
		case line == noTestsWarning:
			warned = true
		case okLine.MatchString(line):
			if !warned && !strings.HasSuffix(line, noTestsSuffix) {
				return true
			}
			warned = false
		}
	}
	return false
}

func (f runFilter) matchedJSON(output string) bool {
	for line := range strings.SplitSeq(output, "\n") {
		var event struct{ Action, Test string }
		if json.Unmarshal([]byte(line), &event) == nil && event.Action == "run" && event.Test != "" && f.matchesName(event.Test) {
			return true
		}
	}
	return false
}
