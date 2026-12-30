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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrometheusMetricsContractSnippets(t *testing.T) {
	const metric = `var count = p.NewCounter(p.CounterOpts{Namespace: "pd", Name: "count_total"})`
	tests := []struct{ name, source, sibling, violation string }{
		{"valid across files", metric, `func init() { p.MustRegister(count) }`, ""},
		{"default registerer declared in later file", metric + `; func init() { reg.MustRegister(count) }`, `var reg = p.DefaultRegisterer`, ""},
		{"wrapped registerer declared later", metric + `; func setCustom() { reg = p.NewRegistry() }; func init() { reg.MustRegister(count) }`,
			`import q "` + prometheusImportPath + `"; var reg = q.WrapRegistererWith(nil, base); var base = q.DefaultRegisterer`, ""},
		{"missing namespace", `var _ = p.CounterOpts{Name: "count"}`, "", "non-empty Namespace"},
		{"invalid namespace", `var _ = p.GaugeOpts{Namespace: "Bad-Name", Name: "count"}`, "", "Namespace must be snake_case"},
		{"invalid subsystem", `var _ = p.GaugeOpts{Namespace: "pd", Subsystem: "Bad-Name", Name: "count"}`, "", "Subsystem must be snake_case"},
		{"invalid name", `var _ = p.GaugeOpts{Namespace: "pd", Name: name}`, `const name = "Bad-" + "Name"`, "snake_case"},
		{"valid self-referential name", `func f() { name := "request"; name = name + "_total"; _ = p.CounterOpts{Namespace: "pd", Name: name} }`, "", ""},
		{"self-referential name assignment", `func f() { name := "pd_"; name = name + "Count"; _ = p.GaugeOpts{Namespace: "pd", Name: name} }`, "", "snake_case"},
		{"unbounded vector label", `func f() { labels := []string{"region_id"}; p.NewGaugeVec(p.GaugeOpts{Namespace: "pd", Name: "count"}, labels) }`, "", "unbounded metric label region_id"},
		{"reassigned global vector label", `func init() { labels = []string{"region_id"}; p.NewGaugeVec(p.GaugeOpts{Namespace: "pd", Name: "count"}, labels) }`,
			`var labels []string`, "unbounded metric label region_id"},
		{"unbounded constant label", `var _ = p.GaugeOpts{Namespace: "pd", Name: "count", ConstLabels: labels}`, `const key = "request_id"; var labels = p.Labels{key: "sample"}`, "unbounded metric label request_id"},
		{"valid descriptor name", `var _ = p.NewDesc(name, "", nil, nil)`,
			`import q "` + prometheusImportPath + `"; var name = q.BuildFQName("pd", "", "count")`, ""},
		{"invalid descriptor name", `var _ = p.NewDesc("count", "", nil, nil)`, "", "metric descriptor name must be snake_case"},
		{"unbounded descriptor variable label", `var _ = p.NewDesc("pd_count", "", []string{"peer_id"}, nil)`, "", "unbounded metric label peer_id"},
		{"unbounded descriptor constant label", `var _ = p.NewDesc("pd_count", "", nil, p.Labels{"region_id": "sample"})`, "", "unbounded metric label region_id"},
		{"unregistered assignment", `var count p.Gauge`, `func f() { count = p.NewGauge(p.GaugeOpts{Namespace: "pd", Name: "count"}) }`, "count must be passed to MustRegister or Register"},
		{"default registerer", metric, `func init() { p.DefaultRegisterer.MustRegister(count) }`, ""},
		{"wrapped registerer", metric, `func f() error { reg := p.WrapRegistererWith(nil, p.DefaultRegisterer); return reg.Register(count) }`, ""},
		{"checked register error", metric, `func init() { if err := p.Register(count); err != nil { panic(err) } }`, ""},
		{"assigned registerer wrapper", metric, `func init() { var reg = p.DefaultRegisterer; reg = p.WrapRegistererWithPrefix("test_", reg); reg.MustRegister(count) }`, ""},
		{"non_default_registerer", metric, `func initReg(reg p.Registerer) { reg.MustRegister(count) }`, "count must be passed to MustRegister or Register"},
		{"discarded_register_error", metric, `func init() { p.DefaultRegisterer.Register(count) }`, "Register error discarded"},
		{"blank register error", metric, `func init() { _ = p.Register(count) }`, "Register error discarded"},
		{"unrelated_register", metric, `type other struct{}; func (other) Register(any) {}; func init() { var o other; o.Register(count) }`, "count must be passed to MustRegister or Register"},
		{"replaced registerer", metric, `func init() { reg := p.DefaultRegisterer; reg = p.NewRegistry(); reg.MustRegister(count) }`, "count must be passed to MustRegister or Register"},
	}
	const imports = "package sample\nimport p \"" + prometheusImportPath + "\"\n"
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fset := token.NewFileSet()
			metrics, err := parser.ParseFile(fset, "metrics.go", imports+tt.source, 0)
			require.NoError(t, err)
			siblingImports := imports
			if strings.HasPrefix(tt.sibling, "import ") {
				siblingImports = "package sample\n"
			}
			sibling, err := parser.ParseFile(fset, "sibling.go", siblingImports+tt.sibling, 0)
			require.NoError(t, err)
			violations := prometheusViolations(fset, []*ast.File{metrics, sibling})
			if tt.violation == "" {
				require.Empty(t, violations)
			} else {
				require.Len(t, violations, 1)
				require.Contains(t, violations[0], tt.violation)
			}
		})
	}
}

func TestCheckPrometheusMetrics(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	require.NoError(t, err)
	defer root.Close()
	require.ErrorContains(t, checkPrometheusMetrics(root), "no Go packages")
	require.NoError(t, root.Mkdir("testdata", 0o700))
	require.NoError(t, root.WriteFile(filepath.Join("testdata", "broken.go"), []byte("invalid Go"), 0o600))
	require.NoError(t, root.WriteFile("ignored_test.go", []byte("invalid Go"), 0o600))
	require.NoError(t, root.WriteFile("metrics.go", []byte("package sample\nimport \""+prometheusImportPath+"\"\n"+
		"var _ = prometheus.GaugeOpts{Namespace: \"pd\", Name: \"Bad-Name\"}"), 0o600))
	require.ErrorContains(t, checkPrometheusMetrics(root), "metric name must be snake_case")
	require.NoError(t, root.WriteFile("broken.go", []byte("invalid Go"), 0o600))
	require.ErrorContains(t, checkPrometheusMetrics(root), "broken.go:1")
}
