// Copyright 2019 Dolthub, Inc.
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
//
// This file incorporates work covered by the following copyright and
// permission notice:
//
// Copyright 2016 Attic Labs, Inc. All rights reserved.
// Licensed under the Apache License, version 2.0:
// http://www.apache.org/licenses/LICENSE-2.0

package chunks

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/nustiueudinastea/dolt/go/store/hash"
)

func TestMemoryStoreTestSuite(t *testing.T) {
	suite.Run(t, &MemoryStoreTestSuite{})
}

type MemoryStoreTestSuite struct {
	ChunkStoreTestSuite
}

func (suite *MemoryStoreTestSuite) SetupTest() {
	suite.Factory = NewMemoryStoreFactory()
}

func (suite *MemoryStoreTestSuite) TearDownTest() {
	suite.Factory.Shutter()
}

// TestMemoryStoreSweeperLifecycle checks what the documentation of MarkAndSweeper
// says about the order its methods are called in.
func TestMemoryStoreSweeperLifecycle(t *testing.T) {
	ctx := context.Background()
	errInjected := errors.New("injected failure")
	saved, other, garbage := NewChunk([]byte("saved")), NewChunk([]byte("other")), NewChunk([]byte("garbage"))
	noAddrs := func(Chunk, func(hash.Hash) error) error { return nil }
	keepAll := func(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil }

	// run gives |f| a sweeper for a store with all three chunks.
	run := func(name string, f func(t *testing.T, ms *MemoryStoreView, sweeper *msvMarkAndSweeper)) {
		t.Run(name, func(t *testing.T) {
			ms := (&MemoryStorage{}).NewView().(*MemoryStoreView)
			for _, c := range []Chunk{saved, other, garbage} {
				require.NoError(t, ms.Put(ctx, c, noopGetAddrs))
			}
			ok, err := ms.Commit(ctx, saved.Hash(), hash.Hash{})
			require.NoError(t, err)
			require.True(t, ok)

			require.NoError(t, ms.BeginGC(ctx, func(hash.Hash) bool { return false }, GCMode_Full))
			defer ms.EndGC(GCMode_Full)
			sweeper, err := ms.MarkAndSweepChunks(ctx, noAddrs, keepAll, ms, GCConfig{Mode: GCMode_Full}, false)
			require.NoError(t, err)
			f(t, ms, sweeper.(*msvMarkAndSweeper))
			for range 2 {
				require.NoError(t, sweeper.Close(ctx))
			}
		})
	}
	requireUnusable := func(t *testing.T, sweeper *msvMarkAndSweeper, cause error) {
		t.Helper()
		for range 2 {
			require.ErrorIs(t, sweeper.SaveHashes(ctx, hash.NewHashSet(other.Hash())), cause)
			fin, err := sweeper.Finalize(ctx)
			require.ErrorIs(t, err, cause)
			require.Nil(t, fin)
		}
	}
	requireHas := func(t *testing.T, ms *MemoryStoreView, expected ...Chunk) {
		t.Helper()
		require.Equal(t, len(expected), ms.Len())
		for _, c := range expected {
			ok, err := ms.Has(ctx, c.Hash())
			require.NoError(t, err)
			require.True(t, ok)
		}
	}

	run("CloseBeforeFinalize", func(t *testing.T, ms *MemoryStoreView, sweeper *msvMarkAndSweeper) {
		require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(saved.Hash())))
		require.NoError(t, sweeper.Close(ctx))
		requireUnusable(t, sweeper, errSweeperClosed)
		requireHas(t, ms, saved, other, garbage)
	})

	run("CloseBeforeSave", func(t *testing.T, _ *MemoryStoreView, sweeper *msvMarkAndSweeper) {
		require.NoError(t, sweeper.Close(ctx))
		requireUnusable(t, sweeper, errSweeperClosed)
	})

	// Whatever is done with the sweeper afterwards, the finalizer publishes what
	// had been saved when it was returned.
	run("UseAfterFinalize", func(t *testing.T, ms *MemoryStoreView, sweeper *msvMarkAndSweeper) {
		require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(saved.Hash())))
		fin, err := sweeper.Finalize(ctx)
		require.NoError(t, err)
		require.Nil(t, sweeper.keepers, "the finalizer must not share these")
		requireUnusable(t, sweeper, errSweeperFinalized)
		require.NoError(t, sweeper.Close(ctx))
		requireUnusable(t, sweeper, errSweeperClosed)

		require.Len(t, fin.(msvGcFinalizer).keepers, 1)
		require.NoError(t, fin.SwapChunksInStore(ctx))
		require.NoError(t, fin.Close())
		requireHas(t, ms, saved)
	})

	run("Empty", func(t *testing.T, _ *MemoryStoreView, sweeper *msvMarkAndSweeper) {
		fin, err := sweeper.Finalize(ctx)
		require.NoError(t, err)
		require.Empty(t, fin.(msvGcFinalizer).keepers)
		require.NoError(t, fin.Close())
	})

	// The sweeper stays failed once the cause is gone, and also once it is closed.
	requireFailed := func(t *testing.T, ms *MemoryStoreView, sweeper *msvMarkAndSweeper, cause error) {
		t.Helper()
		sweeper.filter, sweeper.getAddrs = keepAll, noAddrs
		requireUnusable(t, sweeper, cause)
		require.NoError(t, sweeper.Close(ctx))
		requireUnusable(t, sweeper, cause)
		requireHas(t, ms, saved, other, garbage)
	}
	run("FailedFilter", func(t *testing.T, ms *MemoryStoreView, sweeper *msvMarkAndSweeper) {
		require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(saved.Hash())))
		sweeper.filter = func(context.Context, hash.HashSet) (hash.HashSet, error) { return nil, errInjected }
		require.ErrorIs(t, sweeper.SaveHashes(ctx, hash.NewHashSet(other.Hash())), errInjected)
		requireFailed(t, ms, sweeper, errInjected)
	})
	run("FailedGetAddrs", func(t *testing.T, ms *MemoryStoreView, sweeper *msvMarkAndSweeper) {
		sweeper.getAddrs = func(Chunk, func(hash.Hash) error) error { return errInjected }
		require.ErrorIs(t, sweeper.SaveHashes(ctx, hash.NewHashSet(saved.Hash())), errInjected)
		requireFailed(t, ms, sweeper, errInjected)
	})
	// An absent chunk reads as an empty one, which must not be published under the
	// hash which is missing, and which an address walker cannot handle.
	missing := NewChunk([]byte("never stored")).Hash()
	run("MissingRequested", func(t *testing.T, ms *MemoryStoreView, sweeper *msvMarkAndSweeper) {
		sweeper.getAddrs = func(c Chunk, _ func(hash.Hash) error) error {
			require.False(t, c.IsEmpty(), "walked a missing chunk")
			return nil
		}
		require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(saved.Hash())))
		err := sweeper.SaveHashes(ctx, hash.NewHashSet(other.Hash(), missing))
		require.ErrorContains(t, err, "dangling references")
		require.ErrorContains(t, err, missing.String())
		require.Nil(t, sweeper.keepers)
		requireFailed(t, ms, sweeper, err)
	})
	run("MissingReferenced", func(t *testing.T, ms *MemoryStoreView, sweeper *msvMarkAndSweeper) {
		// saved -> other -> missing
		var walked []hash.Hash
		sweeper.getAddrs = func(c Chunk, cb func(hash.Hash) error) error {
			walked = append(walked, c.Hash())
			if c.Hash() == saved.Hash() {
				return cb(other.Hash())
			}
			return cb(missing)
		}
		err := sweeper.SaveHashes(ctx, hash.NewHashSet(saved.Hash()))
		require.ErrorContains(t, err, "dangling references")
		require.ErrorContains(t, err, missing.String())
		require.Equal(t, []hash.Hash{saved.Hash(), other.Hash()}, walked)
		require.Nil(t, sweeper.keepers)
		requireFailed(t, ms, sweeper, err)
	})
	run("FailedRead", func(t *testing.T, ms *MemoryStoreView, sweeper *msvMarkAndSweeper) {
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, sweeper.SaveHashes(canceled, hash.NewHashSet(saved.Hash())), context.Canceled)
		requireFailed(t, ms, sweeper, context.Canceled)
	})
}
