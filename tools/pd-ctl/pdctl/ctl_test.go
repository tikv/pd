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

func TestGCBarrierErrorOutput(t *testing.T) {
	for _, args := range [][]string{
		{"gc-barrier", "show", "backup"},
		{"gc-barrier", "set", "backup", "--global", "--ts", "0"},
		{"gc-barrier", "delete", "backup", "--unified", "--unknown"},
	} {
		t.Run(args[1], func(t *testing.T) {
			root := GetRootCmd()
			var stdout, stderr bytes.Buffer
			root.SetOut(&stdout)
			root.SetErr(&stderr)
			root.SetArgs(args)
			require.False(t, executeCommand(root))
			require.Empty(t, stdout.String())
			require.NotEmpty(t, stderr.String())
		})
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
