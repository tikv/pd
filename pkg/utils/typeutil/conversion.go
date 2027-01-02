// Copyright 2016 TiKV Project Authors.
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

package typeutil

import (
	"encoding/binary"
	"encoding/json"
	"strconv"

	"github.com/tikv/pd/pkg/errs"
)

// BytesToUint64 converts a byte slice to uint64.
func BytesToUint64(b []byte) (uint64, error) {
	if len(b) != 8 {
		return 0, errs.ErrBytesToUint64.FastGenByArgs(len(b))
	}

	return binary.BigEndian.Uint64(b), nil
}

// Uint64ToBytes converts uint64 to a byte slice.
func Uint64ToBytes(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}

// BoolToUint64 converts bool to uint64.
func BoolToUint64(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

// BoolToInt converts bool to int.
func BoolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// JSONToUint64 converts a JSON number to uint64. It accepts both float64, the
// default number type of encoding/json, and json.Number, produced by a decoder
// calling UseNumber, so integer IDs above 2^53-1 keep full precision.
func JSONToUint64(v any) (uint64, bool) {
	switch n := v.(type) {
	case float64:
		return uint64(n), true
	case json.Number:
		id, err := strconv.ParseUint(n.String(), 10, 64)
		if err == nil {
			return id, true
		}
		// Keep decimal and exponent spellings below the float64 precision limit.
		f, err := n.Float64()
		if err != nil || f < 0 || f >= 1<<53 {
			return 0, false
		}
		return uint64(f), true
	default:
		return 0, false
	}
}

// JSONToUint64Slice converts JSON slice to uint64 slice.
func JSONToUint64Slice(from any) ([]uint64, bool) {
	items, ok := from.([]any)
	if !ok {
		return nil, false
	}
	to := make([]uint64, 0, len(items))
	for _, item := range items {
		id, ok := JSONToUint64(item)
		if !ok {
			return nil, false
		}
		to = append(to, id)
	}
	return to, true
}
