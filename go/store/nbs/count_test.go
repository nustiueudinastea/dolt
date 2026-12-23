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
	"math"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

// On 32-bit platforms, 64-bit atomics panic unless they are aligned to 8 bytes. A
// plain uint64 in a struct is only aligned to 4 there, while an atomic.Uint64, which
// this has to be for the test to compile, always is.
func TestCountPutsAligned(t *testing.T) {
	st, _, _ := makeTestLocalStore(t, defaultMaxTables)
	defer st.Close()
	var putCount *atomic.Uint64 = &st.putCount
	require.Zero(t, unsafe.Offsetof(st.putCount)%8)
	require.Zero(t, uintptr(unsafe.Pointer(putCount))%8)

	for i, c := range fakeChunks(3) {
		require.NoError(t, st.Put(context.Background(), c, noopGetAddrs))
		require.EqualValues(t, i+1, putCount.Load())
	}
}

// countBarrier is a chunkSource whose first count waits for |resume| to be closed.
type countBarrier struct {
	chunkSource
	counted         atomic.Bool
	entered, resume chan struct{}
}

func (b *countBarrier) count() uint32 {
	if b.counted.CompareAndSwap(false, true) {
		close(b.entered)
		<-b.resume
	}
	return b.chunkSource.count()
}

// A commit moves chunks from the memtable to a journal which Count may already
// have a reference to.
func TestCountDuringJournalCommit(t *testing.T) {
	ctx := context.Background()
	st := openTestJournalingStore(t, t.TempDir())
	commitTestChunks(t, st, 1)
	c := chunks.NewChunk([]byte("in the memtable"))
	require.NoError(t, st.Put(ctx, c, noopGetAddrs))
	last, err := st.Root(ctx)
	require.NoError(t, err)

	st.mu.Lock()
	require.EqualValues(t, 1, st.memtable.count())
	require.Empty(t, st.tables.novel)
	require.IsType(t, journalChunkSource{}, st.tables.upstream[journalAddr])
	barrier := &countBarrier{
		chunkSource: st.tables.upstream[journalAddr],
		entered:     make(chan struct{}),
		resume:      make(chan struct{}),
	}
	st.tables.upstream[journalAddr] = barrier
	st.mu.Unlock()

	var count uint32
	counted := make(chan struct{})
	var countErr error
	go func() {
		defer close(counted)
		count, countErr = st.Count(ctx)
	}()
	waitFor(t, barrier.entered, "Count to get to the journal")

	// If the commit can go ahead now, let it finish before the journal is counted.
	// Otherwise it has to wait for Count.
	excluded := !st.mu.TryLock()
	if !excluded {
		st.mu.Unlock()
	}
	var ok bool
	var commitErr error
	committed := make(chan struct{})
	go func() {
		defer close(committed)
		ok, commitErr = st.Commit(ctx, c.Hash(), last)
	}()
	if excluded {
		require.Eventually(t, func() bool {
			// This fails once the commit is waiting for the lock.
			if st.mu.TryRLock() {
				st.mu.RUnlock()
				return false
			}
			return true
		}, 30*time.Second, time.Millisecond)
	} else {
		waitFor(t, committed, "the commit")
	}
	close(barrier.resume)
	waitFor(t, counted, "Count")
	waitFor(t, committed, "the commit")

	require.NoError(t, countErr)
	require.EqualValues(t, 2, count)
	require.NoError(t, commitErr)
	require.True(t, ok)
	count, err = st.Count(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
	require.NoError(t, st.Close())
}

func TestCountDuringManyJournalCommits(t *testing.T) {
	st := openTestJournalingStore(t, t.TempDir())
	const commits = 50
	var started, finished atomic.Uint32
	eg, ctx := errgroup.WithContext(context.Background())
	eg.Go(func() error {
		last, err := st.Root(ctx)
		if err != nil {
			return err
		}
		for _, c := range fakeChunks(commits) {
			started.Add(1)
			if err := st.Put(ctx, c, noopGetAddrs); err != nil {
				return err
			}
			finished.Add(1)
			if _, err := st.Commit(ctx, c.Hash(), last); err != nil {
				return err
			}
			last = c.Hash()
		}
		return nil
	})
	eg.Go(func() error {
		for ctx.Err() == nil && finished.Load() < commits {
			least := finished.Load()
			count, err := st.Count(ctx)
			if err != nil {
				return err
			}
			most := started.Load()
			if count < least || count > most {
				t.Errorf("counted %d chunks when there were %d to %d", count, least, most)
			}
		}
		return nil
	})
	require.NoError(t, eg.Wait())
	require.NoError(t, st.Close())
}

func TestJournalCountDoesNotWrap(t *testing.T) {
	const wraps = uint64(math.MaxUint32) + 1
	// An int has room for these on every platform.
	require.Equal(t, wraps, sumLens(math.MaxInt32, math.MaxInt32, 2))
	if most := uint64(math.MaxUint32); most <= math.MaxInt {
		require.Equal(t, wraps, sumLens(int(most), 1))
		require.Equal(t, 3*most, sumLens(int(most), int(most), int(most)))
	}
	require.Zero(t, sumLens())

	idx := newRangeIndex()
	require.Zero(t, idx.count64())
	require.Zero(t, idx.committedCount64())
	idx.putCached(toAddr16(rawTableHash(0)), Range{})
	idx.put(rawTableHash(1), Range{})
	idx.put(rawTableHash(2), Range{})
	idx.uncommitted[rawTableHash(3)] = Range{}
	require.EqualValues(t, 4, idx.count64())
	require.EqualValues(t, 3, idx.committedCount64())
}

// wideCountSource is countSource for sources which can have more chunks, which
// only the journal can.
type wideCountSource struct {
	emptyChunkSource
	n uint64
}

func (s wideCountSource) hash() hash.Hash { return journalAddr }
func (s wideCountSource) count64() uint64 { return s.n }
func (s wideCountSource) count() uint32   { return uint32(min(s.n, math.MaxUint32)) }

func TestJournalCountTooLargeForManifest(t *testing.T) {
	const most = math.MaxUint32
	for _, n := range []uint64{0, 1, most, most + 1, most + 2} {
		journal := chunkSourceSet{journalAddr: wideCountSource{n: n}}
		specs, err := toSpecs(chunkSources{journal[journalAddr]})
		switch {
		case n == 0:
			require.ErrorContains(t, err, "no sources")
		case n > most:
			require.ErrorIs(t, err, errTooManyChunksToCount)
		default:
			require.NoError(t, err)
			require.Equal(t, []tableSpec{{journalAddr, uint32(n)}}, specs)
		}

		for name, ts := range map[string]*tableSet{
			"Novel":    {novel: journal},
			"Upstream": {upstream: journal},
			"Both":     {novel: journal, upstream: journal},
		} {
			require.Equal(t, n, ts.count64(), name)
			require.EqualValues(t, min(n, most), ts.count(), name)

			specs, err := ts.toSpecs()
			switch {
			case n > most:
				require.ErrorIs(t, err, errTooManyChunksToCount, name)
				require.Nil(t, specs, name)
			case n > 0:
				require.NoError(t, err, name)
				require.Equal(t, []tableSpec{{journalAddr, uint32(n)}}, specs, name)
			case name == "Novel":
				require.NoError(t, err, name)
				require.Empty(t, specs, name)
			default:
				require.ErrorContains(t, err, "no upstream chunks", name)
			}
		}

		// However many chunks it has, it is not mistaken for an empty source.
		flat, err := (&tableSet{novel: journal}).flatten(context.Background())
		require.NoError(t, err)
		require.Equal(t, n > 0, len(flat.upstream) == 1)
	}
}
