// Copyright 2017 TiKV Project Authors.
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

package kv

import (
	"context"

	"github.com/google/btree"

	"github.com/pingcap/errors"
	"github.com/pingcap/failpoint"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

type memoryKV struct {
	syncutil.RWMutex
	tree     *btree.BTreeG[memoryKVItem]
	revision int64
}

// NewMemoryKV returns an in-memory kvBase.
func NewMemoryKV() Base {
	return &memoryKV{
		tree: btree.NewG(2, func(i, j memoryKVItem) bool {
			return i.Less(&j)
		}),
	}
}

type memoryKVItem struct {
	key, value     string
	revision       int64
	createRevision int64
}

// Less compares two memoryKVItem.
func (s *memoryKVItem) Less(than *memoryKVItem) bool {
	return s.key < than.key
}

// Load loads the value for the key.
func (kv *memoryKV) Load(key string) (string, error) {
	kv.RLock()
	defer kv.RUnlock()
	item, ok := kv.tree.Get(memoryKVItem{key: key})
	if !ok {
		return "", nil
	}
	return item.value, nil
}

// LoadRange loads the keys in the range of [key, endKey).
func (kv *memoryKV) LoadRange(key, endKey string, limit int) (keys, values []string, err error) {
	failpoint.Inject("withRangeLimit", func(val failpoint.Value) {
		rangeLimit, ok := val.(int)
		if ok && limit > rangeLimit {
			failpoint.Return(nil, nil, errors.Errorf("limit %d exceed max rangeLimit %d", limit, rangeLimit))
		}
	})
	kv.RLock()
	defer kv.RUnlock()
	keys = make([]string, 0, limit)
	values = make([]string, 0, limit)
	kv.tree.AscendRange(memoryKVItem{key: key}, memoryKVItem{key: endKey}, func(item memoryKVItem) bool {
		keys = append(keys, item.key)
		values = append(values, item.value)
		if limit > 0 {
			return len(keys) < limit
		}
		return true
	})
	return keys, values, nil
}

// Save saves the key-value pair.
func (kv *memoryKV) Save(key, value string) error {
	kv.Lock()
	defer kv.Unlock()
	kv.revision++
	kv.storeLocked(key, value, kv.revision)
	return nil
}

func (kv *memoryKV) storeLocked(key, value string, revision int64) {
	item, exists := kv.tree.Get(memoryKVItem{key: key})
	createRevision := item.createRevision
	if !exists {
		createRevision = revision
	}
	kv.tree.ReplaceOrInsert(memoryKVItem{key: key, value: value, revision: revision, createRevision: createRevision})
}

// Remove removes the key.
func (kv *memoryKV) Remove(key string) error {
	kv.Lock()
	defer kv.Unlock()

	if _, ok := kv.tree.Delete(memoryKVItem{key: key}); ok {
		kv.revision++
	}
	return nil
}

// memTxn implements kv.Txn.
type memTxn struct {
	kv  *memoryKV
	ctx context.Context
	// mu protects ops and reads.
	mu    syncutil.Mutex
	ops   []*op
	reads map[string]memoryKVItem
}

// op represents an Operation that memKV can execute.
type op struct {
	t   opType
	key string
	val string
}

type opType int

const (
	tPut opType = iota
	tDelete
)

// RunInTxn runs the user provided function f in a transaction.
// If user provided function returns error, then transaction will not be committed.
func (kv *memoryKV) RunInTxn(ctx context.Context, f func(txn Txn) error) error {
	txn := &memTxn{kv: kv, ctx: ctx}
	if err := f(txn); err != nil {
		return err
	}
	_, err := txn.commit()
	return err
}

// RunInTxnWithRevision guards revision reads under the same lock as the writes.
func (kv *memoryKV) RunInTxnWithRevision(ctx context.Context, f func(Txn) error) (int64, error) {
	txn := &memRevisionTxn{&memTxn{kv: kv, ctx: ctx, reads: make(map[string]memoryKVItem)}}
	if err := f(txn); err != nil {
		return 0, err
	}
	return txn.commit()
}

type memRevisionTxn struct{ *memTxn }

// LoadWithRevision pins the key's first observed revision until commit.
func (txn *memRevisionTxn) LoadWithRevision(key string) (string, int64, error) {
	txn.mu.Lock()
	defer txn.mu.Unlock()
	item, ok := txn.reads[key]
	if !ok {
		txn.kv.RLock()
		item, _ = txn.kv.tree.Get(memoryKVItem{key: key})
		txn.kv.RUnlock()
		txn.reads[key] = item
	}
	return item.value, item.revision, nil
}

// LoadWithRevisions returns both revisions from the same pinned transaction read.
func (txn *memRevisionTxn) LoadWithRevisions(key string) (value string, modRevision, createRevision int64, err error) {
	value, modRevision, err = txn.LoadWithRevision(key)
	txn.mu.Lock()
	defer txn.mu.Unlock()
	return value, modRevision, txn.reads[key].createRevision, err
}

// Save appends a save operation to ops.
func (txn *memTxn) Save(key, value string) error {
	txn.mu.Lock()
	defer txn.mu.Unlock()

	txn.ops = append(txn.ops, &op{
		t:   tPut,
		key: key,
		val: value,
	})
	return nil
}

// Remove appends a remove operation to ops.
func (txn *memTxn) Remove(key string) error {
	txn.mu.Lock()
	defer txn.mu.Unlock()

	txn.ops = append(txn.ops, &op{
		t:   tDelete,
		key: key,
	})
	return nil
}

// Load executes base's load directly.
func (txn *memTxn) Load(key string) (string, error) {
	return txn.kv.Load(key)
}

// LoadRange executes base's load range directly.
func (txn *memTxn) LoadRange(key, endKey string, limit int) (keys []string, values []string, err error) {
	return txn.kv.LoadRange(key, endKey, limit)
}

// commit executes operations in ops.
func (txn *memTxn) commit() (int64, error) {
	// Check context first to make sure transaction is not cancelled.
	select {
	default:
	case <-txn.ctx.Done():
		return 0, txn.ctx.Err()
	}
	// Lock txn.mu to protect memTxn ops.
	txn.mu.Lock()
	defer txn.mu.Unlock()
	// Lock kv.lock to protect the execution of the batch,
	// making the execution atomic.
	txn.kv.Lock()
	defer txn.kv.Unlock()
	for key, read := range txn.reads {
		current, _ := txn.kv.tree.Get(memoryKVItem{key: key})
		if current.revision != read.revision {
			return 0, errs.ErrEtcdTxnConflict.FastGenByArgs()
		}
	}
	nextRevision := txn.kv.revision + 1
	for _, op := range txn.ops {
		switch op.t {
		case tPut:
			txn.kv.revision = nextRevision
			txn.kv.storeLocked(op.key, op.val, nextRevision)
		case tDelete:
			if _, ok := txn.kv.tree.Delete(memoryKVItem{key: op.key}); ok {
				txn.kv.revision = nextRevision
			}
		}
	}
	return txn.kv.revision, nil
}
