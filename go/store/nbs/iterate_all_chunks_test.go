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
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/constants"
	"github.com/dolthub/dolt/go/store/hash"
)

// pausedIteration is an iteration over all chunks of a store, which is stopped in
// its first callback until |resume| is called.
type pausedIteration struct {
	t       *testing.T
	release chan struct{}
	done    chan struct{}
	// Only valid once |done| is closed.
	got  map[hash.Hash][]byte
	errs []error
}

// startPausedIteration returns once the first callback is running. |inCallback| is
// called for every chunk, after the pause.
func startPausedIteration(t *testing.T, st *NomsBlockStore, tolerant bool, inCallback func(chunks.Chunk)) *pausedIteration {
	t.Helper()
	it := &pausedIteration{
		t:       t,
		release: make(chan struct{}),
		done:    make(chan struct{}),
		got:     make(map[hash.Hash][]byte),
	}
	entered := make(chan struct{})
	first := true
	cb := func(c chunks.Chunk) {
		if first {
			first = false
			close(entered)
			<-it.release
		}
		it.got[c.Hash()] = c.Data()
		if inCallback != nil {
			inCallback(c)
		}
	}
	go func() {
		defer close(it.done)
		var err error
		if tolerant {
			err = st.TolerantIterateAllChunks(context.Background(), cb, func(file string, err error) {
				it.errs = append(it.errs, fmt.Errorf("%s: %w", file, err))
			})
		} else {
			err = st.IterateAllChunks(context.Background(), cb)
		}
		if err != nil {
			it.errs = append(it.errs, err)
		}
	}()
	waitFor(t, entered, "the iteration to start")
	return it
}

// resume lets the iteration finish, and returns the chunks it was given.
func (it *pausedIteration) resume() map[hash.Hash][]byte {
	it.t.Helper()
	close(it.release)
	waitFor(it.t, it.done, "the iteration to finish")
	require.Empty(it.t, it.errs)
	return it.got
}

func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func forBothIterators(t *testing.T, f func(t *testing.T, tolerant bool)) {
	t.Run("Strict", func(t *testing.T) { f(t, false) })
	t.Run("Tolerant", func(t *testing.T) { f(t, true) })
}

// addTestArchives adds archives directly to |dir|, the directory of |st|, and
// returns what is in them.
func addTestArchives(t *testing.T, st *NomsBlockStore, dir string, sizes ...int) map[hash.Hash][]byte {
	t.Helper()
	ctx := context.Background()
	contents := make(map[hash.Hash][]byte)
	updates := make(map[hash.Hash]uint32)
	for _, n := range sizes {
		ta := buildValidateTestArchive(t, n)
		require.NoError(t, os.WriteFile(filepath.Join(dir, ta.fileName()), ta.data, 0o600))
		updates[ta.name] = ta.chunkCount
		ar, err := ta.open(t, openOpts{})
		require.NoError(t, err)
		for i := range ta.chunkCount {
			h := reconstructHashFromPrefixAndSuffix(ar.indexReader.getPrefix(i), ar.indexReader.getSuffix(i))
			contents[h], err = ar.get(ctx, h, &Stats{})
			require.NoError(t, err)
		}
		require.NoError(t, ar.close())
	}
	_, err := st.UpdateManifest(ctx, updates)
	require.NoError(t, err)
	return contents
}

// allTablesConjoiner conjoins everything there is, if that is at least 3 tables.
type allTablesConjoiner struct{}

func (allTablesConjoiner) conjoinRequired(ts *tableSet) bool { return len(ts.upstream) >= 3 }

func (allTablesConjoiner) chooseConjoinees(specs []tableSpec, _ *tableSet) ([]tableSpec, error) {
	return specs, nil
}

func TestIterateAllChunksDuringConjoin(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{"Tables", "Archives", "Mixed"} {
		t.Run(kind, func(t *testing.T) {
			forBothIterators(t, func(t *testing.T, tolerant bool) {
				dir := makeInitializedLocalDir(t)
				q := NewUnlimitedMemQuotaProvider()
				// This maps the indexes of archives, so using one which is closed crashes.
				st, err := newLocalStore(ctx, constants.FormatDoltString, dir, defaultMemTableSize, noopConjoiner{}, q, true)
				require.NoError(t, err)

				want := make(map[hash.Hash][]byte)
				if kind != "Archives" {
					for i := range 3 {
						_, written := addSingleTableWithChunks(t, ctx, st, fmt.Sprintf("table-%d", i), 3+i)
						mergeChunkMaps(want, written)
					}
				}
				if kind != "Tables" {
					mergeChunkMaps(want, addTestArchives(t, st, dir, 3, 4, 5))
				}
				st.mu.Lock()
				old := st.tables
				st.conjoiner = allTablesConjoiner{}
				st.mu.Unlock()
				require.GreaterOrEqual(t, len(old.upstream), 3)

				it := startPausedIteration(t, st, tolerant, func(c chunks.Chunk) {
					// This is what fsck does.
					got, err := st.Get(ctx, c.Hash())
					if err != nil || string(got.Data()) != string(c.Data()) {
						t.Errorf("chunk %s: got %q, %v", c.Hash(), got.Data(), err)
					}
				})
				// This one is added after the iteration started, and is not part of it.
				_, later := addSingleTableWithChunks(t, ctx, st, "trigger", 1)
				waitConjoinIdle(t, st)
				require.EqualValues(t, 1, st.ConjoinStats().Completed)
				require.Zero(t, st.ConjoinStats().Failed)
				st.mu.RLock()
				for name := range old.upstream {
					require.NotContains(t, st.tables.upstream, name, "not conjoined")
				}
				st.mu.RUnlock()
				require.Zero(t, old.refs.cnt.Load(), "the old table set is still open")

				require.Equal(t, want, it.resume())

				require.NoError(t, st.Close())
				require.Zero(t, q.Usage())
				assertProtectedEmpty(t, st.persister.(*fsTablePersister))
				mergeChunkMaps(want, later)
				verifyAllChunksReadable(t, ctx, dir, want)
			})
		})
	}
}

// A GC waits for outstanding reads before it starts, and holds up new ones in the
// meantime. The callback of an iteration would be waiting for itself.
func TestIterateAllChunksCallbackReadsDuringBeginGC(t *testing.T) {
	ctx := context.Background()
	forBothIterators(t, func(t *testing.T, tolerant bool) {
		st, _, q := makeTestLocalStore(t, defaultMaxTables)
		want := commitTestChunks(t, st, 16)
		it := startPausedIteration(t, st, tolerant, func(c chunks.Chunk) {
			_, err := st.Get(ctx, c.Hash())
			if err != nil {
				t.Errorf("chunk %s: %v", c.Hash(), err)
			}
		})
		began := make(chan struct{})
		go func() {
			defer close(began)
			if err := st.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full); err != nil {
				t.Errorf("BeginGC: %v", err)
			}
		}()
		waitFor(t, began, "BeginGC")
		require.Len(t, it.resume(), len(want))
		st.EndGC(chunks.GCMode_Full)
		require.NoError(t, st.Close())
		require.Zero(t, q.Usage())
	})
}

// The journal can be written to and replaced while its chunks are iterated over.
func TestIterateAllChunksOfJournal(t *testing.T) {
	ctx := context.Background()
	forBothIterators(t, func(t *testing.T, tolerant bool) {
		st := openTestJournalingStore(t, t.TempDir())
		want := commitTestChunks(t, st, 16)
		it := startPausedIteration(t, st, tolerant, nil)

		done := make(chan struct{})
		go func() {
			defer close(done)
			last, err := st.Root(ctx)
			if err != nil {
				t.Errorf("Root: %v", err)
				return
			}
			c := chunks.NewChunk([]byte("committed during the iteration"))
			if err := st.Put(ctx, c, noopGetAddrs); err != nil {
				t.Errorf("Put: %v", err)
				return
			}
			if ok, err := st.Commit(ctx, c.Hash(), last); err != nil || !ok {
				t.Errorf("Commit: %v, %v", ok, err)
			}
		}()
		waitFor(t, done, "a commit")
		runTestGC(t, st, want)

		got := it.resume()
		require.Len(t, got, len(want))
		for h, c := range want {
			require.Equal(t, c.Data(), got[h])
		}
		require.NoError(t, st.Close())
	})
}

func TestIterateAllChunksClose(t *testing.T) {
	forBothIterators(t, func(t *testing.T, tolerant bool) {
		st, _, q := makeTestLocalStore(t, defaultMaxTables)
		want := commitTestChunks(t, st, 16)
		waiting := make(chan struct{}, 1)
		st._testDrainWaitHook = func() {
			select {
			case waiting <- struct{}{}:
			default:
			}
		}
		it := startPausedIteration(t, st, tolerant, nil)
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			if err := st.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		waitFor(t, waiting, "Close to wait for the iteration")
		select {
		case <-closed:
			t.Fatal("closed the store during an iteration")
		default:
		}
		require.Len(t, it.resume(), len(want))
		waitFor(t, closed, "Close")
		require.Zero(t, q.Usage())
	})
}
