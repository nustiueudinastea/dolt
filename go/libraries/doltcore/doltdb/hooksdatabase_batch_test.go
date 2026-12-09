// Copyright 2026 Dolthub, Inc.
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

package doltdb

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/datas"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

type recordedDatasetHook struct {
	id   string
	head hash.Hash
}

type recordingCommitHook struct {
	mu           sync.Mutex
	seen         []recordedDatasetHook
	forWorkSets  bool
	forRepWrites bool
	onExecute    func(ctx context.Context, ds datas.Dataset, db *DoltDB)
}

func (h *recordingCommitHook) Execute(ctx context.Context, ds datas.Dataset, db *DoltDB) (func(context.Context) error, error) {
	head, _ := ds.MaybeHeadAddr()
	h.mu.Lock()
	h.seen = append(h.seen, recordedDatasetHook{id: ds.ID(), head: head})
	cb := h.onExecute
	h.mu.Unlock()
	if cb != nil {
		cb(ctx, ds, db)
	}
	return nil, nil
}

func (h *recordingCommitHook) ExecuteForWorkingSets() bool  { return h.forWorkSets }
func (h *recordingCommitHook) ExecuteForReplicaWrite() bool { return h.forRepWrites }

func (h *recordingCommitHook) recorded() []recordedDatasetHook {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]recordedDatasetHook, len(h.seen))
	copy(out, h.seen)
	return out
}

func newInMemDoltDBForHookTest(t *testing.T) (*DoltDB, hash.Hash) {
	t.Helper()
	ctx := context.Background()
	st := &chunks.TestStorage{}
	cs := st.NewViewWithDefaultFormat()
	ddb, err := DoltDBFromCS(cs, "")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ddb.Close()) })
	require.NoError(t, ddb.WriteEmptyRepo(ctx, "main", "test", "test@example.com"))
	mainDS, err := ddb.db.GetDataset(ctx, "refs/heads/main")
	require.NoError(t, err)
	mainHead, ok := mainDS.MaybeHeadAddr()
	require.True(t, ok)
	return ddb, mainHead
}

func TestSetCommitHeadsAtRootExecutesCommitHooks(t *testing.T) {
	ctx := context.Background()
	ddb, mainHead := newInMemDoltDBForHookTest(t)

	// Delete refs/heads/b2 from inside the first hook callback to prove the
	// second hook still receives the exact published Dataset rather than a
	// post-mutation GetDataset lookup.
	var deleteErr error
	hook := &recordingCommitHook{
		onExecute: func(ctx context.Context, ds datas.Dataset, db *DoltDB) {
			if ds.ID() == "refs/heads/b1" {
				b2, err := db.db.Database.GetDataset(ctx, "refs/heads/b2")
				if err != nil {
					deleteErr = err
					return
				}
				_, deleteErr = db.db.Database.Delete(ctx, b2, "")
			}
		},
	}
	ddb.PrependCommitHooks(ctx, hook)

	rootBefore, err := datas.ChunkStoreFromDatabase(ddb.db).Root(ctx)
	require.NoError(t, err)

	res, err := ddb.SetCommitHeadsAtRoot(ctx, rootBefore, []datas.CommitHeadEdit{
		{DatasetID: "refs/heads/b1", TargetHead: mainHead},
		{DatasetID: "refs/heads/b2", TargetHead: mainHead},
	})
	require.NoError(t, err)
	require.True(t, res.Applied)
	require.NoError(t, deleteErr)
	require.Equal(t, []recordedDatasetHook{
		{id: "refs/heads/b1", head: mainHead},
		{id: "refs/heads/b2", head: mainHead},
	}, hook.recorded())

	// Failed / conflicted publication must not invoke commit hooks.
	_, err = ddb.SetCommitHeadsAtRoot(ctx, rootBefore, []datas.CommitHeadEdit{
		{DatasetID: "refs/heads/b3", TargetHead: mainHead},
	})
	require.ErrorIs(t, err, datas.ErrOptimisticLockFailed)
	require.Len(t, hook.recorded(), 2)
}
