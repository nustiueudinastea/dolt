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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/constants"
	"github.com/dolthub/dolt/go/store/hash"
)

// GC holds a read buffer per concurrent read, so it runs fewer of them than an
// ordinary read does.
func TestGetManyReadLimit(t *testing.T) {
	ctx := context.Background()
	st, err := NewLocalStore(ctx, constants.FormatDoltString, t.TempDir(), defaultMemTableSize, NewUnlimitedMemQuotaProvider(), false)
	require.NoError(t, err)
	defer st.Close()

	for _, c := range []struct {
		name  string
		mode  gcDependencyMode
		limit int
	}{
		{"Normal", gcDependencyMode_TakeDependency, 16},
		{"GC", gcDependencyMode_NoDependency, 4},
	} {
		t.Run(c.name, func(t *testing.T) {
			started := 0
			err := st.getManyWithFunc(ctx, hash.NewHashSet(hash.Of([]byte("absent"))), c.mode,
				func(_ context.Context, _ chunkReader, eg *errgroup.Group, _ []getRecord, _ keeperF, _ *Stats) (bool, gcBehavior, error) {
					release := make(chan struct{})
					defer close(release)
					for eg.TryGo(func() error { <-release; return nil }) {
						started++
						if started > 100 {
							break
						}
					}
					return false, gcBehavior_Continue, nil
				},
				func(context.Context, []chunks.Chunk) {},
			)
			require.NoError(t, err)
			require.Equal(t, c.limit, started)
		})
	}
}

// fakeToChunker is a chunk whose decompression a test controls.
type fakeToChunker struct {
	chunks.Chunk
	toChunk func() (chunks.Chunk, error)
}

func (f fakeToChunker) ToChunk() (chunks.Chunk, error) { return f.toChunk() }
func (f fakeToChunker) CompressedSize() uint32         { return uint32(f.Size()) }

// concurrentSource delivers every chunk asked of it from its own goroutine.
type concurrentSource map[hash.Hash]ToChunker

func (s concurrentSource) getManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker), _ gcDependencyMode) error {
	var wg sync.WaitGroup
	for h := range hashes {
		if tc, ok := s[h]; ok {
			wg.Add(1)
			go func() {
				defer wg.Done()
				found(ctx, tc)
			}()
		}
	}
	wg.Wait()
	return nil
}

// collectingWriter records what it is given. It is deliberately unsynchronized,
// because the sweeper promises to add chunks one at a time.
type collectingWriter struct {
	GenericTableWriter
	added []hash.Hash
}

func (w *collectingWriter) AddChunk(tc ToChunker) (uint32, error) {
	w.added = append(w.added, tc.Hash())
	return tc.CompressedSize(), nil
}

func newFakeSweeper(src CompressedChunkStoreForGC, getAddrs chunks.GetAddrs) (*markAndSweeper, *collectingWriter) {
	w := &collectingWriter{}
	return &markAndSweeper{
		src:      src,
		getAddrs: getAddrs,
		filter:   func(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil },
		visited:  make(hash.HashSet),
		gcc:      &gcCopier{writer: w},
		gcConfig: chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: chunks.IncrementalGCTablesDisabled},
	}, w
}

func fakeChunks(n int) []chunks.Chunk {
	cs := make([]chunks.Chunk, n)
	for i := range cs {
		cs[i] = chunks.NewChunk([]byte{byte(i), byte(i >> 8), 1})
	}
	return cs
}

func TestSaveHashesDecodesConcurrentlyAndWalksSerially(t *testing.T) {
	const n = 8
	src := make(concurrentSource)
	roots := make(hash.HashSet)
	// Every decode waits for all of the others to have started, which can only
	// happen if none of them holds a lock the rest need.
	var arrived sync.WaitGroup
	arrived.Add(n)
	for _, c := range fakeChunks(n) {
		roots.Insert(c.Hash())
		src[c.Hash()] = fakeToChunker{c, func() (chunks.Chunk, error) {
			arrived.Done()
			arrived.Wait()
			return c, nil
		}}
	}

	var walking, overlaps atomic.Int32
	sweeper, w := newFakeSweeper(src, func(chunks.Chunk, func(hash.Hash) error) error {
		if walking.Add(1) != 1 {
			overlaps.Add(1)
		}
		time.Sleep(time.Millisecond)
		walking.Add(-1)
		return nil
	})

	done := make(chan error, 1)
	go func() { done <- sweeper.SaveHashes(context.Background(), roots) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("chunks are being decompressed one at a time")
	}
	require.Zero(t, overlaps.Load(), "getAddrs was called concurrently")
	require.Len(t, w.added, n)
	require.Equal(t, roots, hash.NewHashSet(w.added...))
}

func TestSaveHashesKeepsFirstError(t *testing.T) {
	ctx := context.Background()
	errDecode := errors.New("decode failure")
	errWalk := errors.New("walk failure")
	cs := fakeChunks(3)
	child := cs[2]

	t.Run("DecodeError", func(t *testing.T) {
		src := concurrentSource{cs[0].Hash(): fakeToChunker{cs[0], func() (chunks.Chunk, error) { return chunks.Chunk{}, errDecode }}}
		sweeper, w := newFakeSweeper(src, func(chunks.Chunk, func(hash.Hash) error) error {
			t.Error("walked a chunk which did not decode")
			return nil
		})
		require.ErrorIs(t, sweeper.SaveHashes(ctx, hash.NewHashSet(cs[0].Hash())), errDecode)
		require.Empty(t, w.added)
		require.Empty(t, sweeper.visited)
	})

	// The walk of one chunk fails while the other is still being decompressed,
	// outside of any lock. That second failure comes later and must lose.
	t.Run("LaterDecodeErrorDoesNotReplaceWalkError", func(t *testing.T) {
		decoding := make(chan struct{})
		walkFailed := make(chan struct{})
		src := concurrentSource{
			cs[0].Hash(): fakeToChunker{cs[0], func() (chunks.Chunk, error) {
				<-decoding
				return cs[0], nil
			}},
			cs[1].Hash(): fakeToChunker{cs[1], func() (chunks.Chunk, error) {
				close(decoding)
				<-walkFailed
				return chunks.Chunk{}, errDecode
			}},
		}
		sweeper, w := newFakeSweeper(src, func(_ chunks.Chunk, cb func(hash.Hash) error) error {
			defer close(walkFailed)
			require.NoError(t, cb(child.Hash()))
			return errWalk
		})
		err := sweeper.SaveHashes(ctx, hash.NewHashSet(cs[0].Hash(), cs[1].Hash()))
		require.ErrorIs(t, err, errWalk)
		require.NotErrorIs(t, err, errDecode)
		require.Empty(t, w.added)
		require.Empty(t, sweeper.visited)
	})
}
