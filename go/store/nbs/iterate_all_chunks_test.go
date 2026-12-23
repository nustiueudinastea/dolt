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
	entered chan struct{}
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
	it := launchPausedIteration(t, st, tolerant, inCallback)
	waitFor(t, it.entered, "the iteration to start")
	return it
}

// launchPausedIteration is startPausedIteration without waiting for the callback.
func launchPausedIteration(t *testing.T, st *NomsBlockStore, tolerant bool, inCallback func(chunks.Chunk)) *pausedIteration {
	it := &pausedIteration{
		t:       t,
		entered: make(chan struct{}),
		release: make(chan struct{}),
		done:    make(chan struct{}),
		got:     make(map[hash.Hash][]byte),
	}
	first := true
	cb := func(c chunks.Chunk) {
		if first {
			first = false
			close(it.entered)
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

// A GC retires the journal it replaces, but not between an iteration choosing what
// to read and having a file of its own to read the journal from.
func TestIterateAllChunksJournalRetirement(t *testing.T) {
	ctx := context.Background()
	for _, startBefore := range []string{"BeginGC", "Swap"} {
		t.Run(startBefore, func(t *testing.T) {
			forBothIterators(t, func(t *testing.T, tolerant bool) {
				st := openTestJournalingStore(t, t.TempDir())
				want := commitTestChunks(t, st, 16)
				st.mu.RLock()
				journal := st.chunkJournal().wr
				st.mu.RUnlock()
				require.NotNil(t, journal)

				retired := func() bool {
					journal.lock.RLock()
					defer journal.lock.RUnlock()
					return journal.journal == nil || journal.closing
				}
				pinned := make(chan struct{})
				st._testIterationPinnedHook = func() {
					close(pinned)
					// Go on once the GC is waiting for this. If it does not, it gets to
					// retire the journal first.
					for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
						st.mu.RLock()
						waiting := st.gcInstallPending
						st.mu.RUnlock()
						if waiting {
							// Give it the time to do that anyway.
							time.Sleep(20 * time.Millisecond)
							if retired() {
								t.Error("retired the journal while it is in use")
							}
							return
						}
						if retired() {
							t.Error("the GC did not wait")
							return
						}
					}
					t.Error("there was no GC")
				}

				var it *pausedIteration
				start := func() {
					it = launchPausedIteration(t, st, tolerant, func(c chunks.Chunk) {
						// This is what fsck does.
						got, err := st.Get(ctx, c.Hash())
						if err != nil || string(got.Data()) != string(c.Data()) {
							t.Errorf("chunk %s: got %q, %v", c.Hash(), got.Data(), err)
						}
					})
					waitFor(t, pinned, "the iteration to choose its sources")
				}

				if startBefore == "BeginGC" {
					start()
				}
				require.NoError(t, st.BeginGC(ctx, nil, chunks.GCMode_Full))
				gcConfig := chunks.NewGCConfig(chunks.GCMode_Full, chunks.NoArchive, chunks.IncrementalGCTablesDisabled)
				keepAll := func(_ context.Context, hashes hash.HashSet) (hash.HashSet, error) { return hashes, nil }
				sweeper, err := st.MarkAndSweepChunks(ctx, noopWalkAddrs, keepAll, nil, gcConfig, false)
				require.NoError(t, err)
				keepers := make(hash.HashSet)
				for h := range want {
					keepers.Insert(h)
				}
				require.NoError(t, sweeper.SaveHashes(ctx, keepers))
				finalizer, err := sweeper.Finalize(ctx)
				require.NoError(t, err)
				require.NoError(t, sweeper.Close(ctx))
				if startBefore == "Swap" {
					start()
				}
				require.NoError(t, finalizer.SwapChunksInStore(ctx))
				require.NoError(t, finalizer.Close())
				st.EndGC(chunks.GCMode_Full)

				// All of that happened even though the iteration has only just begun.
				require.True(t, retired())
				select {
				case <-it.entered:
				case <-it.done:
					t.Fatalf("the iteration ended early: %v", it.errs)
				case <-time.After(30 * time.Second):
					t.Fatal("timed out waiting for the iteration to start")
				}
				st.mu.RLock()
				require.Zero(t, st.outstandingReads)
				require.Equal(t, 1, st.outstandingIterations)
				st.mu.RUnlock()

				got := it.resume()
				require.Len(t, got, len(want))
				for h, c := range want {
					require.Equal(t, c.Data(), got[h])
				}
				require.NoError(t, st.Close())
			})
		})
	}
}

func TestIterateAllChunksJournalUnreadable(t *testing.T) {
	ctx := context.Background()
	forBothIterators(t, func(t *testing.T, tolerant bool) {
		st := openTestJournalingStore(t, t.TempDir())
		_, inTable := addSingleTableWithChunks(t, ctx, st, "table", 3)
		commitTestChunks(t, st, 4)

		st.mu.RLock()
		journal := st.chunkJournal().wr
		st.mu.RUnlock()
		setPath := func(path string) (old string) {
			journal.lock.Lock()
			defer journal.lock.Unlock()
			old, journal.path = journal.path, path
			return old
		}
		path := setPath(filepath.Join(t.TempDir(), "missing"))

		got := make(map[hash.Hash][]byte)
		cb := func(c chunks.Chunk) { got[c.Hash()] = c.Data() }
		if tolerant {
			var errs []error
			require.NoError(t, st.TolerantIterateAllChunks(ctx, cb, func(file string, err error) {
				require.Equal(t, journalAddr.String(), file)
				errs = append(errs, err)
			}))
			require.Len(t, errs, 1)
			require.ErrorIs(t, errs[0], os.ErrNotExist)
			require.Equal(t, inTable, got)
		} else {
			require.ErrorIs(t, st.IterateAllChunks(ctx, cb), os.ErrNotExist)
			require.Empty(t, got)
		}
		st.mu.RLock()
		require.Zero(t, st.outstandingReads)
		require.Zero(t, st.outstandingIterations)
		st.mu.RUnlock()

		setPath(path)
		require.NoError(t, st.Close())
	})
}

// Spilling a memtable to a journal which has been committed to makes the same
// journal both a novel and an upstream source.
func TestIterateAndCountSpilledJournal(t *testing.T) {
	ctx := context.Background()
	forBothIterators(t, func(t *testing.T, tolerant bool) {
		dir := t.TempDir()
		st := openTestJournalingStore(t, dir)
		tableChunks := 2
		table, written := addSingleTableWithChunks(t, ctx, st, "table", tableChunks)
		// There is room for one chunk.
		st.mu.Lock()
		st.memtableSz = 100
		st.memtable = nil
		st.mu.Unlock()
		newChunk := func(name string) chunks.Chunk {
			return chunks.NewChunk(fmt.Appendf(nil, "%-80s", name))
		}

		committed := newChunk("committed")
		require.NoError(t, st.Put(ctx, committed, noopGetAddrs))
		last, err := st.Root(ctx)
		require.NoError(t, err)
		ok, err := st.Commit(ctx, committed.Hash(), last)
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, st.Put(ctx, newChunk("spilled"), noopGetAddrs))
		require.NoError(t, st.Put(ctx, newChunk("in memory"), noopGetAddrs))

		st.mu.RLock()
		require.Contains(t, st.tables.novel, journalAddr)
		require.Contains(t, st.tables.upstream, journalAddr)
		require.EqualValues(t, 1, st.memtable.count())
		require.EqualValues(t, tableChunks+2, st.tables.count64())
		require.EqualValues(t, tableChunks+2, st.tables.count())
		require.Equal(t, 2, st.tables.Size())

		// The journal takes up space once as well.
		tableInfo, err := os.Stat(filepath.Join(dir, table.String()))
		require.NoError(t, err)
		journal := st.chunkJournal().wr
		require.NotZero(t, journal.currentSize())
		wantSize := uint64(tableInfo.Size() + journal.currentSize())
		physical, err := st.tables.physicalLen()
		require.NoError(t, err)
		require.Equal(t, wantSize, physical)
		require.NotZero(t, journal.uncompressedSize())
		wantUncompressed := journal.uncompressedSize()
		for _, data := range written {
			wantUncompressed += uint64(len(data))
		}
		uncompressed, err := st.tables.uncompressedLen()
		require.NoError(t, err)
		require.Equal(t, wantUncompressed, uncompressed)
		st.mu.RUnlock()
		size, err := st.Size(ctx)
		require.NoError(t, err)
		require.Equal(t, wantSize, size)
		count, err := st.Count(ctx)
		require.NoError(t, err)
		require.EqualValues(t, tableChunks+3, count)

		// Only what is committed is iterated over.
		calls := make(map[hash.Hash]int)
		cb := func(c chunks.Chunk) { calls[c.Hash()]++ }
		if tolerant {
			require.NoError(t, st.TolerantIterateAllChunks(ctx, cb, func(file string, err error) {
				t.Errorf("%s: %v", file, err)
			}))
		} else {
			require.NoError(t, st.IterateAllChunks(ctx, cb))
		}
		want := map[hash.Hash]int{committed.Hash(): 1}
		for h := range written {
			want[h] = 1
		}
		require.Equal(t, want, calls)
		require.NoError(t, st.Close())
	})
}
