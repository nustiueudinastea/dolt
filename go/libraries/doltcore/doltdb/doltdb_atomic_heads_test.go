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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/libraries/doltcore/ref"
	"github.com/nustiueudinastea/dolt/go/store/datas"
)

func mainDSRef(name string) ref.DoltRef { return ref.NewBranchRef(name) }

func TestSetHeadsAtRootWithWorkingSetsExecutesCommitHooks(t *testing.T) {
	ctx := context.Background()
	ddb, mainHead := newInMemDoltDBForHookTest(t)

	emptyRootVal, err := ddb.ResolveCommitRef(ctx, mainDSRef("main"))
	require.NoError(t, err)
	rootVal, err := emptyRootVal.GetRootValue(ctx)
	require.NoError(t, err)
	rootHash, err := rootVal.HashOf()
	require.NoError(t, err)
	wsAddr, err := ddb.WriteCleanWorkingSet(ctx, rootHash, rootHash, &datas.WorkingSetMeta{
		Name: "test", Email: "test@example.com", Timestamp: 1, Description: "ws",
	})
	require.NoError(t, err)
	wsAddr2, err := ddb.WriteCleanWorkingSet(ctx, rootHash, rootHash, &datas.WorkingSetMeta{
		Name: "test", Email: "test@example.com", Timestamp: 2, Description: "ws2",
	})
	require.NoError(t, err)

	// Mutate workingSets/heads/b1 during the first hook callback to prove the
	// second hook still receives the batch-published wsAddr, not wsAddr2.
	var mutateErr error
	commitOnlyHook := &recordingCommitHook{
		forWorkSets: false,
		onExecute: func(ctx context.Context, ds datas.Dataset, db *DoltDB) {
			if ds.ID() == "refs/heads/b1" {
				curRoot, err := datas.ChunkStoreFromDatabase(db.db).Root(ctx)
				if err != nil {
					mutateErr = err
					return
				}
				publisher := db.db.Database.(atomicHeadsPublisher)
				_, mutateErr = publisher.SetHeadsAtRootWithWorkingSets(ctx, curRoot, nil, []datas.WorkingSetHeadEdit{
					{DatasetID: "workingSets/heads/b1", ExpectedHead: wsAddr, TargetHead: wsAddr2},
				})
			}
		},
	}
	withWSHook := &recordingCommitHook{forWorkSets: true}
	ddb.PrependCommitHooks(ctx, commitOnlyHook, withWSHook)

	rootBefore, err := datas.ChunkStoreFromDatabase(ddb.db).Root(ctx)
	require.NoError(t, err)

	res, err := ddb.SetHeadsAtRootWithWorkingSets(ctx, rootBefore,
		[]datas.CommitHeadEdit{{DatasetID: "refs/heads/b1", TargetHead: mainHead}},
		[]datas.WorkingSetHeadEdit{{DatasetID: "workingSets/heads/b1", TargetHead: wsAddr}},
	)
	require.NoError(t, err)
	require.True(t, res.Applied)
	require.NoError(t, mutateErr)
	require.Equal(t, []recordedDatasetHook{
		{id: "refs/heads/b1", head: mainHead},
	}, commitOnlyHook.recorded())
	require.Equal(t, []recordedDatasetHook{
		{id: "refs/heads/b1", head: mainHead},
		{id: "workingSets/heads/b1", head: wsAddr},
	}, withWSHook.recorded())

	// Failed / conflicted publication must not invoke commit hooks.
	_, err = ddb.SetHeadsAtRootWithWorkingSets(ctx, rootBefore,
		[]datas.CommitHeadEdit{{DatasetID: "refs/heads/b2", TargetHead: mainHead}},
		[]datas.WorkingSetHeadEdit{{DatasetID: "workingSets/heads/b2", TargetHead: wsAddr}},
	)
	require.ErrorIs(t, err, datas.ErrOptimisticLockFailed)
	require.Len(t, commitOnlyHook.recorded(), 1)
	require.Len(t, withWSHook.recorded(), 2)
}
