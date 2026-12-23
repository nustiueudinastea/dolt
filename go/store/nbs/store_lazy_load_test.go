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

package nbs

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

// A journaling store has no tables until something loads it, which has to work
// whatever is called first.
func TestLazyLoadFirstOperation(t *testing.T) {
	ctx := context.Background()
	noopErr := func(string, error) {}

	for _, op := range []struct {
		name string
		// run calls the operation. It returns how many of |want| it found, or
		// len(want) if it does not look for any.
		run func(st *NomsBlockStore, want hash.HashSet) (int, error)
	}{
		{"CalcReads", func(st *NomsBlockStore, want hash.HashSet) (int, error) {
			_, _, _, err := CalcReads(st, want, 0, nil)
			return len(want), err
		}},
		{"GenerationalGetManyCompressedNewGen", func(st *NomsBlockStore, want hash.HashSet) (n int, err error) {
			oldGen, _, _ := makeTestLocalStore(t, defaultMaxTables)
			defer oldGen.Close()
			err = NewGenerationalCS(oldGen, st, nil).GetManyCompressed(ctx, want, func(context.Context, ToChunker) { n++ })
			return n, err
		}},
		{"GenerationalGetManyCompressedOldGen", func(st *NomsBlockStore, want hash.HashSet) (n int, err error) {
			newGen, _, _ := makeTestLocalStore(t, defaultMaxTables)
			defer newGen.Close()
			err = NewGenerationalCS(st, newGen, nil).GetManyCompressed(ctx, want, func(context.Context, ToChunker) { n++ })
			return n, err
		}},
		{"OldGenGCFilter", func(st *NomsBlockStore, want hash.HashSet) (int, error) {
			newGen, _, _ := makeTestLocalStore(t, defaultMaxTables)
			defer newGen.Close()
			absent, err := NewGenerationalCS(st, newGen, nil).OldGenGCFilter()(ctx, want)
			return len(want) - len(absent), err
		}},
		{"MarkAndSweepInto", func(st *NomsBlockStore, want hash.HashSet) (int, error) {
			src, _, _ := makeTestLocalStore(t, defaultMaxTables)
			defer src.Close()
			addSingleTableWithChunks(t, ctx, src, "source", 1)
			gcConfig := chunks.NewGCConfig(chunks.GCMode_Default, chunks.NoArchive, chunks.IncrementalGCTablesDisabled)
			sweeper, err := src.MarkAndSweepChunks(ctx, noopWalkAddrs, st.HasMany, st, gcConfig, false)
			if err != nil {
				return 0, err
			}
			return len(want), sweeper.Close(ctx)
		}},
		{"Count", func(st *NomsBlockStore, want hash.HashSet) (int, error) {
			n, err := st.Count(ctx)
			return int(n), err
		}},
		{"Size", func(st *NomsBlockStore, want hash.HashSet) (int, error) {
			_, err := st.Size(ctx)
			return len(want), err
		}},
		{"IterateAllChunks", func(st *NomsBlockStore, want hash.HashSet) (n int, err error) {
			err = st.IterateAllChunks(ctx, func(chunks.Chunk) { n++ })
			return n, err
		}},
		{"TolerantIterateAllChunks", func(st *NomsBlockStore, want hash.HashSet) (n int, err error) {
			err = st.TolerantIterateAllChunks(ctx, func(chunks.Chunk) { n++ }, noopErr)
			return n, err
		}},
	} {
		t.Run(op.name, func(t *testing.T) {
			dir := makeInitializedLocalDir(t)
			st, err := newLocalStore(ctx, "__DOLT__", dir, defaultMemTableSize, noopConjoiner{}, NewUnlimitedMemQuotaProvider(), false)
			require.NoError(t, err)
			_, written := addSingleTableWithChunks(t, ctx, st, "table", 3)
			require.NoError(t, st.Close())
			want := make(hash.HashSet)
			for h := range written {
				want.Insert(h)
			}

			requireCloses := func(t *testing.T, st *NomsBlockStore) {
				st.mu.RLock()
				require.Zero(t, st.outstandingReads)
				require.Zero(t, st.outstandingIterations)
				st.mu.RUnlock()
				closed := make(chan struct{})
				go func() {
					defer close(closed)
					if err := st.Close(); err != nil {
						t.Errorf("Close: %v", err)
					}
				}()
				waitFor(t, closed, "Close")
			}

			t.Run("Loads", func(t *testing.T) {
				st := openTestJournalingStore(t, dir)
				require.Nil(t, st.tables)
				found, err := op.run(st, want)
				require.NoError(t, err)
				require.Equal(t, len(want), found)
				requireCloses(t, st)
			})
			t.Run("FailsToLoad", func(t *testing.T) {
				st := openTestJournalingStore(t, dir)
				require.NoError(t, os.WriteFile(filepath.Join(dir, manifestFileName), []byte("not a manifest"), 0o600))
				_, err := op.run(st, want)
				require.Error(t, err)
				require.ErrorIs(t, err, st.loadErr)
				require.Nil(t, st.tables)
				requireCloses(t, st)
			})
		})
	}
}
