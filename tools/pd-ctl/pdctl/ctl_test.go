// Copyright 2020 TiKV Project Authors.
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

package pdctl

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/tikv/pd/tools/pd-ctl/pdctl/command"
)

func TestGCCommandHelp(t *testing.T) {
	for _, args := range [][]string{{"gc"}, {"gc", "--help"}} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			root := GetRootCmd()
			var stdout, stderr bytes.Buffer
			root.SetOut(&stdout)
			root.SetErr(&stderr)
			root.SetArgs(args)
			require.True(t, executeCommand(root))
			require.Empty(t, stderr.String())
			require.Contains(t, stdout.String(), "pd-ctl gc")
			require.Contains(t, stdout.String(), "\n  state ")
			require.Contains(t, stdout.String(), "\n  barrier ")
			require.Contains(t, stdout.String(), "--timeout")
			require.NotContains(t, stdout.String(), "--include-expired")
			require.NotContains(t, stdout.String(), "--execute")
		})
	}
}

func TestGCBarrierHelp(t *testing.T) {
	root := GetRootCmd()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetArgs([]string{"gc", "barrier", "--help"})
	require.NoError(t, root.Execute())
	require.Contains(t, out.String(), "gc state keyspace <id>")
	require.Contains(t, out.String(), "gc state all")
}

func TestGCCommandErrorOutput(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"gc", "unknown"}, "unknown command"},
		{[]string{"gc", "state", "unknown"}, "unknown command"},
		{[]string{"gc", "barrier", "unknown"}, "unknown command"},
		{[]string{"gc", "--timeout", "0s", "state", "all"}, "timeout must be a positive duration"},
		{[]string{"gc", "state", "keyspace", "invalid"}, "invalid keyspace ID"},
		{[]string{"gc", "state", "all", "--execute"}, "unknown flag"},
		{[]string{"gc", "barrier", "show", "backup"}, "specify exactly one"},
		{[]string{"gc", "barrier", "set", "backup", "--global", "--ts", "0"}, "set requires both"},
		{[]string{"gc", "barrier", "delete", "backup", "--unified", "--unknown"}, "unknown flag"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			root := GetRootCmd()
			var stdout, stderr bytes.Buffer
			root.SetOut(&stdout)
			root.SetErr(&stderr)
			root.SetArgs(tc.args)
			require.False(t, executeCommand(root))
			require.Empty(t, stdout.String())
			require.Contains(t, stderr.String(), tc.want)
			require.NotContains(t, stderr.String(), "Usage:")
		})
	}
}

func TestPDAddrPrecedence(t *testing.T) {
	const envAddr, flagAddr = "http://env:2379", "http://flag:2379"
	for _, tc := range []struct {
		env  string
		args []string
		want string
	}{
		{"", nil, "http://127.0.0.1:2379"},
		{"", []string{"-u", flagAddr}, flagAddr},
		{envAddr, nil, envAddr},
		{envAddr, []string{"-u", flagAddr}, flagAddr},
		{envAddr, []string{"--pd", flagAddr}, flagAddr},
	} {
		t.Setenv("PD_ADDR", tc.env)
		root := GetRootCmd()
		require.NoError(t, root.ParseFlags(tc.args))
		addr, err := root.PersistentFlags().GetString("pd")
		require.NoError(t, err)
		require.Equal(t, tc.want, addr, "PD_ADDR=%q args=%v", tc.env, tc.args)
	}
}

func TestCommandErrorOutput(t *testing.T) {
	for _, annotated := range []bool{false, true} {
		root := &cobra.Command{Use: "pd-ctl", SilenceErrors: true, SilenceUsage: true}
		group := &cobra.Command{Use: "group"}
		if annotated {
			group.Annotations = map[string]string{command.ErrorsToStderrAnnotation: "true"}
		}
		parent := &cobra.Command{Use: "parent"}
		parent.AddCommand(&cobra.Command{
			Use: "leaf",
			RunE: func(*cobra.Command, []string) error {
				return io.ErrUnexpectedEOF
			},
		})
		group.AddCommand(parent)
		root.AddCommand(group)
		var stdout, stderr bytes.Buffer
		root.SetOut(&stdout)
		root.SetErr(&stderr)
		root.SetArgs([]string{"group", "parent", "leaf"})
		require.False(t, executeCommand(root))
		if annotated {
			require.Empty(t, stdout.String())
			require.Contains(t, stderr.String(), io.ErrUnexpectedEOF.Error())
		} else {
			require.Contains(t, stdout.String(), io.ErrUnexpectedEOF.Error())
			require.Empty(t, stderr.String())
		}
	}
}

func newCommand(usage, short string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   usage,
		Short: short,
	}
	return cmd
}

func TestGenCompleter(t *testing.T) {
	re := require.New(t)
	var subCommand = []string{"testa", "testb", "testc", "testdef"}

	rootCmd := &cobra.Command{
		Use:   "roottest",
		Short: "test root cmd",
	}

	cmdA := newCommand("testa", "test a command")
	cmdB := newCommand("testb", "test b command")
	cmdC := newCommand("testc", "test c command")
	cmdDEF := newCommand("testdef", "test def command")

	rootCmd.AddCommand(cmdA, cmdB, cmdC, cmdDEF)

	pc := genCompleter(rootCmd)

	for _, cmd := range subCommand {
		runArray := []rune(cmd)
		inPrefixArray := true
		for _, v := range pc {
			inPrefixArray = true
			if len(runArray) != len(v.GetName())-1 {
				continue
			}
			for i := range runArray {
				if runArray[i] != v.GetName()[i] {
					inPrefixArray = false
				}
			}
			if inPrefixArray == true {
				break
			}
		}

		re.True(inPrefixArray)
	}
}

func TestReadStdin(t *testing.T) {
	re := require.New(t)
	s := []struct {
		in      io.Reader
		targets []string
	}{{
		in:      strings.NewReader(""),
		targets: []string{},
	}, {
		in:      strings.NewReader("a b c"),
		targets: []string{"a", "b", "c"},
	}}
	for _, v := range s {
		in, err := ReadStdin(v.in)
		re.NoError(err)
		re.Len(in, len(v.targets))
		for i, target := range v.targets {
			re.Equal(target, in[i])
		}
	}
}
