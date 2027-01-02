// Copyright 2023 TiKV Project Authors.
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

package handler

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOperatorInput(t *testing.T) {
	re := require.New(t)
	for _, limit := range []string{"3.0", "2.5", "-1", "1e0", "18446744073709551615"} {
		body := []byte(fmt.Sprintf(`{"region_ids":[9007199254740993],"to_store_ids":[18446744073709551615],"retry_limit":%s}`, limit))
		var original map[string]any
		var input OperatorInput
		re.NoError(json.Unmarshal(body, &original))
		re.NoError(json.Unmarshal(body, &input))
		re.Equal(original["retry_limit"], input["retry_limit"])
		re.Equal([]any{json.Number("9007199254740993")}, input["region_ids"])
		stores, ok := parseStoreIDsAndPeerRole(input["to_store_ids"], nil)
		re.True(ok)
		re.Contains(stores, ^uint64(0))
	}
}
