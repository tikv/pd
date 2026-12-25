// Copyright 2022 TiKV Project Authors.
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

package endpoint

import (
	"context"
	"encoding/json"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/pingcap/errors"

	"github.com/tikv/pd/pkg/encryption"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/storage/kv"
)

// StorageEndpoint is the base underlying storage endpoint for all other upper
// specific storage backends. It should define some common storage interfaces and operations,
// which provides the default implementations for all kinds of storages.
type StorageEndpoint struct {
	kv.Base
	encryptionKeyManager *encryption.Manager
	// nextRegionID is the next region ID to be reloaded
	nextRegionID uint64
}

// NewStorageEndpoint creates a new base storage endpoint with the given KV and encryption key manager.
// It should be embedded inside a storage backend.
func NewStorageEndpoint(
	kvBase kv.Base,
	encryptionKeyManager *encryption.Manager,
) *StorageEndpoint {
	return &StorageEndpoint{
		kvBase,
		encryptionKeyManager,
		0,
	}
}

func (se *StorageEndpoint) createRawTxn() (kv.RawTxn, error) {
	rawTxnCapable, ok := se.Base.(kv.RawTxnCapable)
	if !ok {
		return nil, errors.New("storage endpoint does not support raw transaction")
	}
	return rawTxnCapable.CreateRawTxn(), nil
}

func (se *StorageEndpoint) createRawTxnWithContext(ctx context.Context) (kv.RawTxn, error) {
	rawTxnCapable, ok := se.Base.(kv.RawTxnWithContextCapable)
	if !ok {
		return nil, errors.New("storage endpoint does not support raw transaction with context")
	}
	return rawTxnCapable.CreateRawTxnWithContext(ctx), nil
}

// Keep point and prefix reads as etcd Range requests so they retain automatic
// retries. Backends without context support can only check cancellation around I/O.
func (se *StorageEndpoint) loadWithContext(ctx context.Context, key string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var value string
	var err error
	if reader, ok := se.Base.(kv.ReadWithContextCapable); ok {
		value, err = reader.LoadWithContext(ctx, key)
	} else {
		value, err = se.Load(key)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", ctxErr
	}
	return value, err
}

func (se *StorageEndpoint) loadPrefixWithContext(ctx context.Context, prefix string, limit int) (keys, values []string, err error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	end := clientv3.GetPrefixRangeEnd(prefix)
	if reader, ok := se.Base.(kv.ReadWithContextCapable); ok {
		keys, values, err = reader.LoadRangeWithContext(ctx, prefix, end, limit)
	} else {
		keys, values, err = se.LoadRange(prefix, end, limit)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, nil, ctxErr
	}
	return keys, values, err
}

// loadValueWithRevision loads a key and its modification revision in one linearizable read.
// Revision zero means the key is absent; an existing empty value retains its revision.
func (se *StorageEndpoint) loadValueWithRevision(ctx context.Context, key string) (string, int64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	txn, err := se.createRawTxnWithContext(ctx)
	if err != nil {
		return "", 0, err
	}
	response, err := txn.Then(kv.RawTxnOp{Key: key, OpType: kv.RawTxnOpGet}).Commit()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return "", 0, ctxErr
	}
	if err != nil {
		return "", 0, err
	}
	if !response.Succeeded || len(response.Responses) != 1 {
		return "", 0, errs.ErrEtcdTxnResponse.GenWithStackByArgs("invalid response for key " + key)
	}
	pairs := response.Responses[0].KeyValuePairs
	if len(pairs) == 0 {
		return "", 0, nil
	}
	if len(pairs) != 1 || pairs[0].Key != key || pairs[0].ModRevision <= 0 {
		return "", 0, errs.ErrEtcdTxnResponse.GenWithStackByArgs("invalid key or revision for key " + key)
	}
	return pairs[0].Value, pairs[0].ModRevision, nil
}

// RunInTxnWithRevision returns the transaction revision without a follow-up read.
func (se *StorageEndpoint) RunInTxnWithRevision(ctx context.Context, f func(kv.Txn) error) (int64, error) {
	runner, ok := se.Base.(kv.RevisionTxnRunner)
	if !ok {
		return 0, errors.New("storage backend does not support transaction revisions")
	}
	return runner.RunInTxnWithRevision(ctx, f)
}

// RunInTxnWithConditions runs f in a transaction with additional etcd
// comparisons. Backends without conditional transaction support may still run
// transactions that have no additional conditions.
func (se *StorageEndpoint) RunInTxnWithConditions(
	ctx context.Context,
	conditions []clientv3.Cmp,
	f func(txn kv.Txn) error,
) error {
	if len(conditions) == 0 {
		return se.RunInTxn(ctx, f)
	}
	runner, ok := se.Base.(kv.ConditionalTxnRunner)
	if !ok {
		return errors.New("storage backend does not support conditional transactions")
	}
	return runner.RunInTxnWithConditions(ctx, conditions, f)
}

// loadJSON decodes a single key as JSON and returns the zero value for a missing or empty key.
func loadJSON[T any](ctx context.Context, se *StorageEndpoint, key string) (T, error) {
	value, err := se.loadWithContext(ctx, key)
	if err != nil || value == "" {
		var empty T
		return empty, err
	}
	return decodeJSON[T](value)
}

func decodeJSON[T any](value string) (T, error) {
	var data T
	if err := json.Unmarshal([]byte(value), &data); err != nil {
		return data, errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByArgs()
	}
	return data, nil
}

// loadJSONByPrefix loads keys with the given prefix from the StorageEndpoint, and parses them as JSON into type T.
// Returns the loaded keys and the parsed values as type T.
// If `limit` is non-zero, it at most returns `limit` items.
func loadJSONByPrefix[T any](ctx context.Context, se *StorageEndpoint, prefix string, limit int) ([]string, []T, error) {
	keys, values, err := se.loadPrefixWithContext(ctx, prefix, limit)
	if err != nil {
		return nil, nil, err
	}
	if len(keys) == 0 {
		return nil, nil, nil
	}

	data := make([]T, 0, len(keys))
	for _, value := range values {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		item, err := decodeJSON[T](value)
		if err != nil {
			return nil, nil, err
		}
		data = append(data, item)
	}
	return keys, data, nil
}

// NextRegionID returns the next region ID to be reloaded, only for test
func (se *StorageEndpoint) NextRegionID() uint64 {
	return se.nextRegionID
}

// ResetRegionID resets the next region ID to 0, only for test
func (se *StorageEndpoint) ResetRegionID() {
	se.nextRegionID = 0
}
