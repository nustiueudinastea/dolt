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
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
)

// failingFinishWriter takes chunks like any other writer, but cannot be finished.
type failingFinishWriter struct {
	GenericTableWriter
	err error
}

func (w failingFinishWriter) Finish() (uint64, string, error) { return 0, "", w.err }

// sweeperModes is one configuration for each combination of copiers.
var sweeperModes = []struct {
	name    string
	config  chunks.GCConfig
	publish bool
}{
	{"Disabled", chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: chunks.IncrementalGCTablesDisabled}, false},
	{"Publishing", chunks.GCConfig{Mode: chunks.GCMode_Default, IncrementalFileSize: 300}, true},
	{"RotateAll", chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: 300}, false},
}

// TestSweeperLifecycle calls the methods of a sweeper in every order they must
// not be called in. A sweeper which lets that pass can return a finalizer with
// none of the chunks that were saved, and swapping to that loses all of them.
func TestSweeperLifecycle(t *testing.T) {
	ctx := context.Background()
	errFinish := errors.New("injected finish failure")

	for _, mode := range sweeperModes {
		t.Run(mode.name, func(t *testing.T) {
			// run gives |f| a sweeper, and checks that the store is none the
			// worse for whatever it did.
			run := func(name string, f func(t *testing.T, st *NomsBlockStore, d *testDAG, sweeper *markAndSweeper)) {
				t.Run(name, func(t *testing.T) {
					tmp := sinkTempDir(t)
					d := newTestDAG(4)
					st, dir, q := openDAGStore(t, d)
					ms, err := st.MarkAndSweepChunks(ctx, dagAddrs, keepAll, st, mode.config, mode.publish)
					require.NoError(t, err)
					f(t, st, d, ms.(*markAndSweeper))
					require.NoError(t, ms.Close(ctx), "Close must be idempotent")
					assertNoSinkFiles(t, tmp)
					require.NoError(t, st.Close())
					require.Zero(t, q.Usage(), "leaked chunk sources")

					contents := make(map[hash.Hash][]byte)
					for h, c := range d.live {
						contents[h] = c.Data()
					}
					verifyAllChunksReadable(t, ctx, dir, contents)
				})
			}
			requireUnusable := func(t *testing.T, sweeper *markAndSweeper, d *testDAG, cause error) {
				t.Helper()
				for range 2 {
					require.ErrorIs(t, sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)), cause)
					fin, err := sweeper.Finalize(ctx)
					require.ErrorIs(t, err, cause)
					require.Nil(t, fin)
				}
			}

			run("CloseBeforeFinalize", func(t *testing.T, _ *NomsBlockStore, d *testDAG, sweeper *markAndSweeper) {
				require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)))
				require.NoError(t, sweeper.Close(ctx))
				requireUnusable(t, sweeper, d, errSweeperClosed)
			})

			run("CloseBeforeSave", func(t *testing.T, _ *NomsBlockStore, d *testDAG, sweeper *markAndSweeper) {
				require.NoError(t, sweeper.Close(ctx))
				requireUnusable(t, sweeper, d, errSweeperClosed)
			})

			run("DoubleFinalize", func(t *testing.T, st *NomsBlockStore, d *testDAG, sweeper *markAndSweeper) {
				require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)))
				fin, err := sweeper.Finalize(ctx)
				require.NoError(t, err)
				requireUnusable(t, sweeper, d, errSweeperFinalized)
				require.NoError(t, sweeper.Close(ctx))
				requireUnusable(t, sweeper, d, errSweeperClosed)

				// None of which is a problem for the finalizer we did get.
				require.NotEmpty(t, fin.(gcFinalizer).specs)
				require.NoError(t, fin.SwapChunksInStore(ctx))
				require.NoError(t, fin.Close())
			})

			run("FailedFinalize", func(t *testing.T, _ *NomsBlockStore, d *testDAG, sweeper *markAndSweeper) {
				require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)))
				copier := sweeper.gcc
				if copier == nil {
					copier = &sweeper.incrementalGcc.gcCopier
				}
				copier.writer = failingFinishWriter{copier.writer, errFinish}
				fin, err := sweeper.Finalize(ctx)
				require.ErrorIs(t, err, errFinish)
				require.Nil(t, fin)
				requireUnusable(t, sweeper, d, errFinish)
				require.NoError(t, sweeper.Close(ctx))
				// The reason it failed is more useful than that it is closed.
				requireUnusable(t, sweeper, d, errFinish)
			})

			if mode.publish {
				run("FailedIncrementalFinalize", func(t *testing.T, _ *NomsBlockStore, d *testDAG, sweeper *markAndSweeper) {
					require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)))
					copier := &sweeper.incrementalGcc.gcCopier
					copier.writer = failingFinishWriter{copier.writer, errFinish}
					_, err := sweeper.Finalize(ctx)
					require.ErrorIs(t, err, errFinish)
					require.NotNil(t, sweeper.gcc, "the other copier was never finished")
					requireUnusable(t, sweeper, d, errFinish)
				})
			}

			// There may well be nothing to collect, and that is not a failure.
			run("EmptyWalk", func(t *testing.T, _ *NomsBlockStore, _ *testDAG, sweeper *markAndSweeper) {
				require.NoError(t, sweeper.SaveHashes(ctx, hash.HashSet{}))
				fin, err := sweeper.Finalize(ctx)
				require.NoError(t, err)
				require.Empty(t, fin.(gcFinalizer).specs)
				require.NoError(t, fin.Close())
			})

			run("EmptyWithoutWalk", func(t *testing.T, _ *NomsBlockStore, _ *testDAG, sweeper *markAndSweeper) {
				fin, err := sweeper.Finalize(ctx)
				require.NoError(t, err)
				require.Empty(t, fin.(gcFinalizer).specs)
				require.NoError(t, fin.Close())
			})
		})
	}
}

// Whatever made SaveHashes fail, it may have forgotten about chunks which still
// have to be saved, so the sweeper cannot be used again even once the cause is
// gone.
func TestSaveHashesFailureIsPermanent(t *testing.T) {
	ctx := context.Background()
	errInjected := errors.New("injected failure")
	c := fakeChunks(1)[0]
	roots := hash.NewHashSet(c.Hash())
	getAddrs := func(chunks.Chunk, func(hash.Hash) error) error { return nil }
	src := concurrentSource{c.Hash(): ChunkToCompressedChunk(c)}

	requireFailed := func(t *testing.T, sweeper *markAndSweeper, w *collectingWriter, cause error) {
		t.Helper()
		require.Empty(t, sweeper.visited, "a chunk which was not written counts as visited")
		require.ErrorIs(t, sweeper.SaveHashes(ctx, roots), cause)
		_, err := sweeper.Finalize(ctx)
		require.ErrorIs(t, err, cause)
		require.Empty(t, w.added)
	}

	t.Run("Write", func(t *testing.T) {
		sweeper, w := newFakeSweeper(src, getAddrs)
		sweeper.gcc.writer = &failingWriter{w, 0, errInjected}
		require.ErrorIs(t, sweeper.SaveHashes(ctx, roots), errInjected)
		sweeper.gcc.writer = w
		requireFailed(t, sweeper, w, errInjected)
	})
	t.Run("Filter", func(t *testing.T) {
		sweeper, w := newFakeSweeper(src, getAddrs)
		filter := sweeper.filter
		sweeper.filter = func(context.Context, hash.HashSet) (hash.HashSet, error) { return nil, errInjected }
		require.ErrorIs(t, sweeper.SaveHashes(ctx, roots), errInjected)
		sweeper.filter = filter
		requireFailed(t, sweeper, w, errInjected)
	})
	t.Run("Canceled", func(t *testing.T) {
		sweeper, w := newFakeSweeper(src, getAddrs)
		canceled, cancel := context.WithCancelCause(ctx)
		cancel(errInjected)
		require.ErrorIs(t, sweeper.SaveHashes(canceled, roots), errInjected)
		requireFailed(t, sweeper, w, errInjected)
	})
	t.Run("Dangling", func(t *testing.T) {
		sweeper, w := newFakeSweeper(concurrentSource{}, getAddrs)
		err := sweeper.SaveHashes(ctx, roots)
		require.ErrorContains(t, err, "dangling references")
		sweeper.src = src
		requireFailed(t, sweeper, w, err)
	})
}

// A copier is left without a writer when it could not open the next one.
func TestGCCopierWithoutWriter(t *testing.T) {
	ctx := context.Background()
	c := ChunkToCompressedChunk(chunks.NewChunk([]byte("some data")))

	gcc := &gcCopier{}
	require.ErrorIs(t, gcc.addChunk(ctx, c), errNoGCWriter)
	_, _, err := gcc.copyTablesToDir(ctx)
	require.ErrorIs(t, err, errNoGCWriter)
	require.NoError(t, gcc.cancel(ctx))

	rotating := &rotatingGCCopier{}
	require.ErrorIs(t, rotating.addChunk(ctx, c), errNoGCWriter)
	_, err = rotating.finalize(ctx)
	require.ErrorIs(t, err, errNoGCWriter)
	require.NoError(t, rotating.cancel(ctx))
}

// tableSource is a source for a GC with a single table file.
type tableSource struct{ tableReader }

func (s tableSource) getManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker), _ gcDependencyMode) error {
	eg, egCtx := errgroup.WithContext(ctx)
	_, _, err := s.tableReader.getManyCompressed(egCtx, eg, toGetRecords(hashes), found, nil, &Stats{})
	return errors.Join(err, eg.Wait())
}

// A record can be perfectly valid without there being anything in it. No chunk is
// ever written like that, and what walks the addresses of one does not expect it.
func TestGCSweeperEmptyChunk(t *testing.T) {
	ctx := context.Background()
	for name, compressed := range map[string][]byte{
		"Empty": {0},
		// The same length, with more bytes than it takes.
		"EmptyOverlong": {0x80, 0},
	} {
		t.Run(name, func(t *testing.T) {
			record := binary.BigEndian.AppendUint32(bytes.Clone(compressed), crc(compressed))
			ta := buildRawTestTable(t, [][]byte{record}, 0)
			idx, err := parseTableIndexByCopy(ctx, ta.data, &UnlimitedQuotaProvider{})
			require.NoError(t, err)
			require.NoError(t, idx.checkTableFileSize(uint64(len(ta.data))))
			tr, err := newTableReader(ctx, idx, tableReaderAtFromBytes(ta.data), fileBlockSize)
			require.NoError(t, err)
			defer tr.close()

			sweeper, w := newFakeSweeper(tableSource{tr}, func(c chunks.Chunk, _ func(hash.Hash) error) error {
				t.Errorf("walked the addresses of a chunk with %d bytes", len(c.Data()))
				return nil
			})
			roots := hash.NewHashSet(rawTableHash(0))
			for range 2 {
				require.ErrorIs(t, sweeper.SaveHashes(ctx, roots), errEmptyChunk)
				require.ErrorIs(t, sweeper.failure, errEmptyChunk)
			}
			for range 2 {
				fin, err := sweeper.Finalize(ctx)
				require.ErrorIs(t, err, errEmptyChunk)
				require.Nil(t, fin)
			}
			require.ErrorIs(t, sweeper.SaveHashes(ctx, roots), errEmptyChunk)
			require.Empty(t, w.added)
			require.Empty(t, sweeper.visited)
		})
	}
}
