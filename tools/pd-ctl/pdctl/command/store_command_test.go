// Copyright 2027 TiKV Project Authors.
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

package command

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestStoreDeleteAddrCommandRequiresAddress checks that `store delete addr`
// and `store cancel-delete addr` reject a missing <address> argument with a
// clean CLI usage error instead of panicking on args[0].
// See https://github.com/tikv/pd/issues/12152.
func TestStoreDeleteAddrCommandRequiresAddress(t *testing.T) {
	for _, sub := range []string{"delete", "cancel-delete"} {
		for _, args := range [][]string{{sub, "addr"}, {sub, "addr", "x", "y"}} {
			t.Run(fmt.Sprint(args), func(t *testing.T) {
				re := require.New(t)
				cmd := NewStoreCommand()
				cmd.Flags().String("pd", "http://mock-pd:2379", "")
				cmd.SetArgs(args)
				want := fmt.Sprintf("accepts 1 arg(s), received %d", len(args)-2)
				var out bytes.Buffer
				cmd.SetOut(&out)
				cmd.SetErr(&out)
				re.NotPanics(func() {
					err := cmd.Execute()
					re.Error(err)
					re.Contains(err.Error(), want)
				})
				re.Contains(out.String(), want)
			})
		}
	}
}
