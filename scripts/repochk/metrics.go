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
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"iter"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const prometheusImportPath = "github.com/prometheus/client_golang/prometheus"

// checkPrometheusMetrics uses an untyped AST to check the standard Counter,
// Gauge, Histogram and Summary constructors, their Opts, and NewDesc.
// Custom Collector implementations are outside its scope.
func checkPrometheusMetrics(root *os.Root) error {
	fset := token.NewFileSet()
	packages := make(map[string][]*ast.File)
	err := fs.WalkDir(root.FS(), ".", func(path string, entry fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		name := entry.Name()
		if entry.IsDir() && path != "." && (strings.HasPrefix(name, ".") || name == "bin" || name == "vendor" || name == "testdata" || name == "_errdoc-generator") {
			return fs.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		source, err := root.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		file, err := parser.ParseFile(fset, path, source, 0)
		if err == nil {
			key := filepath.Join(filepath.Dir(path), file.Name.Name)
			packages[key] = append(packages[key], file)
		}
		return err
	})
	if err != nil {
		return err
	}
	checked := 0
	var problems []error
	for _, files := range packages {
		if slices.ContainsFunc(files, func(file *ast.File) bool { return prometheusAlias(file) != "" }) {
			checked++
			for _, violation := range prometheusViolations(fset, files) {
				problems = append(problems, errors.New(violation))
			}
		}
	}
	if checked == 0 {
		return errors.New("no Go packages with Prometheus metrics found")
	}
	return errors.Join(problems...)
}

var (
	metricConstructor = regexp.MustCompile(`^New(?:Counter|Gauge|Histogram|Summary)(?:Vec|Func)?$`)
	metricOptions     = regexp.MustCompile(`^(?:Counter|Gauge|Histogram|Summary)Opts$`)
	metricName        = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)
)

func prometheusViolations(fset *token.FileSet, files []*ast.File) []string {
	globals := make(map[string]token.Pos)
	initial := make(map[token.Pos]ast.Expr)
	aliases := make(map[*token.File]string, len(files))
	for _, file := range files {
		aliases[fset.File(file.Pos())] = prometheusAlias(file)
		for name, obj := range file.Scope.Objects {
			globals[name] = obj.Pos()
		}
		for _, decl := range file.Decls {
			if decl, ok := decl.(*ast.GenDecl); ok {
				for id, expr := range metricInitializers(decl) {
					initial[id.Pos()] = expr
				}
			}
		}
	}
	binding := func(id *ast.Ident) token.Pos {
		if id.Obj != nil {
			return id.Obj.Pos()
		}
		return globals[id.Name]
	}
	selector := func(expr ast.Expr) string {
		if sel, ok := ast.Unparen(expr).(*ast.SelectorExpr); ok {
			if id, ok := sel.X.(*ast.Ident); ok && id.Obj == nil && id.Name == aliases[fset.File(id.Pos())] {
				return sel.Sel.Name
			}
		}
		return ""
	}

	type value struct {
		expr ast.Expr
		reg  bool
	}
	updates := make(map[token.Pos]value)
	globalRegisterers := make(map[token.Pos]bool)
	var initialRegisterer func(*ast.Ident) bool
	initialRegisterer = func(id *ast.Ident) bool {
		pos := binding(id)
		if reg, known := globalRegisterers[pos]; known {
			return reg
		}
		globalRegisterers[pos] = false // Also breaks initializer cycles.
		reg := isDefaultRegisterer(initial[pos], selector, initialRegisterer)
		globalRegisterers[pos] = reg
		return reg
	}
	usesDefault := func(expr ast.Expr) bool {
		return isDefaultRegisterer(expr, selector, func(id *ast.Ident) bool {
			if v, ok := updates[binding(id)]; ok {
				return v.reg
			}
			return initialRegisterer(id)
		})
	}
	resolve := func(expr ast.Expr) ast.Expr {
		seen := make(map[token.Pos]bool)
		for {
			id, ok := ast.Unparen(expr).(*ast.Ident)
			if !ok {
				return ast.Unparen(expr)
			}
			pos := binding(id)
			next := initial[pos]
			if v, updated := updates[pos]; updated {
				next = v.expr
			}
			if next == nil || seen[pos] {
				return id
			}
			seen[pos], expr = true, next
		}
	}
	constructed, registered := make(map[token.Pos]string), make(map[token.Pos]bool)
	var violations []string
	report := func(pos token.Pos, problem string) {
		violations = append(violations, fmt.Sprintf("%s: %s", fset.Position(pos), problem))
	}
	checkLabels := func(expr ast.Expr) {
		labels, ok := resolve(expr).(*ast.CompositeLit)
		if !ok {
			return
		}
		for _, label := range labels.Elts {
			if entry, ok := label.(*ast.KeyValueExpr); ok {
				label = entry.Key
			}
			switch name := metricString(label, resolve); name {
			case "region_id", "peer_id", "start_key", "end_key", "request_id", "trace_id", "txn_ts":
				report(label.Pos(), "unbounded metric label "+name)
			}
		}
	}
	track := func(id *ast.Ident, expr ast.Expr) {
		pos := binding(id)
		if call, ok := ast.Unparen(expr).(*ast.CallExpr); ok && pos.IsValid() &&
			globals[id.Name] == pos && metricConstructor.MatchString(selector(call.Fun)) {
			constructed[pos] = id.Name
		}
	}

	inspect := func(decl ast.Decl) {
		clear(updates)
		var rhs []value
		ast.PreorderStack(decl, nil, func(node ast.Node, stack []ast.Node) bool {
			switch node := node.(type) {
			case *ast.GenDecl:
				for id, expr := range metricInitializers(node) {
					track(id, expr)
					if node != decl {
						updates[id.Pos()] = value{expr, usesDefault(expr)}
					}
				}
			case *ast.AssignStmt:
				if node.Tok != token.ASSIGN && node.Tok != token.DEFINE {
					break
				}
				rhs = rhs[:0]
				if len(node.Lhs) == len(node.Rhs) {
					for _, expr := range node.Rhs {
						v := value{expr, usesDefault(expr)}
						if node.Tok == token.ASSIGN {
							if folded := metricString(expr, resolve); folded != "" {
								v.expr = &ast.BasicLit{Kind: token.STRING, Value: strconv.Quote(folded)}
							}
						}
						rhs = append(rhs, v)
					}
				}
				for i, lhs := range node.Lhs {
					if id, ok := ast.Unparen(lhs).(*ast.Ident); ok && binding(id).IsValid() {
						v := value{}
						if i < len(rhs) {
							v = rhs[i]
							track(id, v.expr)
						}
						updates[binding(id)] = v
					}
				}
			case *ast.CallExpr:
				sel, ok := ast.Unparen(node.Fun).(*ast.SelectorExpr)
				if !ok {
					break
				}
				name := selector(sel)
				if (sel.Sel.Name == "MustRegister" || sel.Sel.Name == "Register") && (name != "" || usesDefault(sel.X)) {
					for _, arg := range node.Args {
						if id, ok := ast.Unparen(arg).(*ast.Ident); ok {
							registered[binding(id)] = true
						}
					}
					if sel.Sel.Name == "Register" && discardedCall(node, stack) {
						report(node.Pos(), "Register error discarded. Use MustRegister or handle the error")
					}
				}
				if metricConstructor.MatchString(name) && strings.HasSuffix(name, "Vec") && len(node.Args) > 1 {
					checkLabels(node.Args[1])
				}
				if name == "NewDesc" && len(node.Args) == 4 {
					fqName := metricDescriptorName(node.Args[0], selector, resolve)
					if !metricName.MatchString(fqName) || !strings.Contains(fqName, "_") {
						report(node.Pos(), "metric descriptor name must be snake_case with a namespace separator")
					}
					checkLabels(node.Args[2])
					checkLabels(node.Args[3])
				}
			case *ast.CompositeLit:
				if metricOptions.MatchString(selector(node.Type)) {
					checkMetricOptions(node, resolve, checkLabels, report)
				}
			}
			return true
		})
	}
	for _, file := range files {
		for _, decl := range file.Decls {
			inspect(decl)
		}
	}
	for pos, name := range constructed {
		if !registered[pos] {
			report(pos, name+" must be passed to MustRegister or Register")
		}
	}
	return violations
}

func checkMetricOptions(opts *ast.CompositeLit, resolve func(ast.Expr) ast.Expr, checkLabels func(ast.Expr), report func(token.Pos, string)) {
	fields := make(map[string]string, 3)
	for _, expr := range opts.Elts {
		if field, ok := expr.(*ast.KeyValueExpr); ok {
			if key, ok := field.Key.(*ast.Ident); ok {
				switch key.Name {
				case "Namespace", "Subsystem", "Name":
					fields[key.Name] = metricString(field.Value, resolve)
				case "ConstLabels":
					checkLabels(field.Value)
				}
			}
		}
	}
	if strings.TrimSpace(fields["Namespace"]) == "" {
		report(opts.Pos(), "metric options require a non-empty Namespace")
	} else if !metricName.MatchString(fields["Namespace"]) {
		report(opts.Pos(), "metric Namespace must be snake_case")
	}
	if subsystem := fields["Subsystem"]; subsystem != "" && !metricName.MatchString(subsystem) {
		report(opts.Pos(), "metric Subsystem must be snake_case")
	}
	if !metricName.MatchString(fields["Name"]) {
		report(opts.Pos(), "metric name must be snake_case")
	}
}

func discardedCall(call *ast.CallExpr, stack []ast.Node) bool {
	for _, parent := range slices.Backward(stack) {
		switch parent := parent.(type) {
		case *ast.ParenExpr:
			continue
		case *ast.ExprStmt, *ast.GoStmt, *ast.DeferStmt:
			return true
		case *ast.AssignStmt:
			for i, expr := range parent.Rhs {
				if i < len(parent.Lhs) && ast.Unparen(expr) == call {
					id, _ := ast.Unparen(parent.Lhs[i]).(*ast.Ident)
					return id != nil && id.Name == "_"
				}
			}
		case *ast.ValueSpec:
			for i, expr := range parent.Values {
				if i < len(parent.Names) && ast.Unparen(expr) == call {
					return parent.Names[i].Name == "_"
				}
			}
		}
		break
	}
	return false
}

func metricInitializers(decl *ast.GenDecl) iter.Seq2[*ast.Ident, ast.Expr] {
	return func(yield func(*ast.Ident, ast.Expr) bool) {
		var values []ast.Expr
		for _, spec := range decl.Specs {
			spec, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			if decl.Tok != token.CONST || len(spec.Values) != 0 {
				values = spec.Values
			}
			for i, value := range values[:min(len(values), len(spec.Names))] {
				if !yield(spec.Names[i], value) {
					return
				}
			}
		}
	}
}

func isDefaultRegisterer(expr ast.Expr, selector func(ast.Expr) string, lookup func(*ast.Ident) bool) bool {
	switch expr := ast.Unparen(expr).(type) {
	case *ast.Ident:
		return lookup(expr)
	case *ast.SelectorExpr:
		return selector(expr) == "DefaultRegisterer"
	case *ast.CallExpr:
		switch selector(expr.Fun) {
		case "WrapRegistererWith", "WrapRegistererWithPrefix":
			return len(expr.Args) == 2 && isDefaultRegisterer(expr.Args[1], selector, lookup)
		}
	}
	return false
}

func metricDescriptorName(expr ast.Expr, selector func(ast.Expr) string, resolve func(ast.Expr) ast.Expr) string {
	call, ok := resolve(expr).(*ast.CallExpr)
	if !ok || len(call.Args) != 3 || selector(call.Fun) != "BuildFQName" {
		return metricString(expr, resolve)
	}
	name := metricString(call.Args[2], resolve)
	if name == "" {
		return ""
	}
	for i := 1; i >= 0; i-- {
		if prefix := metricString(call.Args[i], resolve); prefix != "" {
			name = prefix + "_" + name
		}
	}
	return name
}

func prometheusAlias(file *ast.File) string {
	for _, spec := range file.Imports {
		if path, _ := strconv.Unquote(spec.Path.Value); path == prometheusImportPath {
			if spec.Name != nil {
				return spec.Name.Name
			}
			return "prometheus"
		}
	}
	return ""
}

func metricString(expr ast.Expr, resolve func(ast.Expr) ast.Expr) string {
	visiting := make(map[*ast.BinaryExpr]bool)
	var evaluate func(ast.Expr) string
	evaluate = func(expr ast.Expr) string {
		switch value := resolve(expr).(type) {
		case *ast.BasicLit:
			literal, _ := strconv.Unquote(value.Value)
			return literal
		case *ast.BinaryExpr:
			if value.Op == token.ADD && !visiting[value] {
				visiting[value] = true
				result := evaluate(value.X) + evaluate(value.Y)
				delete(visiting, value)
				return result
			}
		}
		return ""
	}
	return evaluate(expr)
}
