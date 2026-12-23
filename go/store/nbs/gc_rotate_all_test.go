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
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/constants"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/util/tempfiles"
)

// dagChunk makes a chunk which references |children|, for dagAddrs to find.
func dagChunk(payload string, children ...hash.Hash) chunks.Chunk {
	data := []byte{byte(len(children))}
	for _, h := range children {
		data = append(data, h[:]...)
	}
	return chunks.NewChunk(append(data, payload...))
}

func dagAddrs(c chunks.Chunk, cb func(hash.Hash) error) error {
	data := c.Data()
	for i := 0; i < int(data[0]); i++ {
		if err := cb(hash.New(data[1+i*hash.ByteLen : 1+(i+1)*hash.ByteLen])); err != nil {
			return err
		}
	}
	return nil
}

func keepAll(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil }

// testDAG is a store's worth of chunks with everything a walk can trip over:
// leaves shared between parents, diamonds, references which skip levels, so that
// a chunk is reached again waves after it was written, and roots which are
// themselves the children of other roots.
type testDAG struct {
	live    map[hash.Hash]chunks.Chunk
	garbage []chunks.Chunk
	leaves  hash.HashSet
	levels  [][]hash.Hash
	root    hash.Hash
}

func newTestDAG(seed int64) *testDAG {
	rng := rand.New(rand.NewSource(seed))
	d := &testDAG{live: make(map[hash.Hash]chunks.Chunk), leaves: make(hash.HashSet)}
	var all []hash.Hash
	addLevel := func(n int, childrenOf func(i int) []hash.Hash) {
		var level []hash.Hash
		for i := 0; i < n; i++ {
			pad := make([]byte, 20+rng.Intn(200))
			rng.Read(pad)
			c := dagChunk(fmt.Sprintf("%d-%d-%x", len(d.levels), i, pad), childrenOf(i)...)
			d.live[c.Hash()] = c
			level = append(level, c.Hash())
		}
		d.levels = append(d.levels, level)
		all = append(all, level...)
	}
	addLevel(24, func(int) []hash.Hash { return nil })
	d.leaves.InsertAll(hash.NewHashSet(all...))
	for _, n := range []int{16, 10, 5} {
		below := d.levels[len(d.levels)-1]
		older := append([]hash.Hash{}, all...)
		addLevel(n, func(i int) []hash.Hash {
			// Neighbours below, so that everything is reachable and pairs of
			// parents share children, plus something from any older level.
			var children []hash.Hash
			for j := i; j < len(below); j += n {
				children = append(children, below[j], below[(j+1)%len(below)])
			}
			return append(children, older[rng.Intn(len(older))])
		})
	}
	top := d.levels[len(d.levels)-1]
	addLevel(1, func(int) []hash.Hash { return append(append([]hash.Hash{}, top...), d.levels[0][0]) })
	d.root = d.levels[len(d.levels)-1][0]
	for i := 0; i < 6; i++ {
		d.garbage = append(d.garbage, dagChunk(fmt.Sprintf("garbage-%d", i), all[i]))
	}
	return d
}

func (d *testDAG) hashes() hash.HashSet {
	hs := make(hash.HashSet)
	for h := range d.live {
		hs.Insert(h)
	}
	return hs
}

// openDAGStore returns a store holding all of |d|, with its root committed.
func openDAGStore(t *testing.T, d *testDAG) (*NomsBlockStore, string, *UnlimitedQuotaProvider) {
	t.Helper()
	ctx := context.Background()
	dir := makeInitializedLocalDir(t)
	q := NewUnlimitedMemQuotaProvider()
	st, err := NewLocalStore(ctx, constants.FormatDoltString, dir, defaultMemTableSize, q, false)
	require.NoError(t, err)
	for _, c := range d.live {
		require.NoError(t, st.Put(ctx, c, noopGetAddrs))
	}
	for _, c := range d.garbage {
		require.NoError(t, st.Put(ctx, c, noopGetAddrs))
	}
	ok, err := st.Commit(ctx, d.root, hash.Hash{})
	require.NoError(t, err)
	require.True(t, ok)
	return st, dir, q
}

// physicalChunks counts how often each chunk is stored across |specs|.
func physicalChunks(t *testing.T, dir string, specs []tableSpec) map[hash.Hash]int {
	t.Helper()
	counts := make(map[hash.Hash]int)
	for _, spec := range specs {
		cs, err := newFileTableReader(context.Background(), dir, spec.name, spec.chunkCount, &UnlimitedQuotaProvider{}, false, noopRefCounter{}, openOpts{deepValidate: true}, &Stats{})
		require.NoError(t, err)
		idx, err := cs.index()
		require.NoError(t, err)
		require.Equal(t, spec.chunkCount, idx.chunkCount())
		for i := uint32(0); i < idx.chunkCount(); i++ {
			var h hash.Hash
			_, err = idx.indexEntry(i, &h)
			require.NoError(t, err)
			counts[h]++
		}
		require.NoError(t, cs.close())
	}
	return counts
}

func requireStoredOnce(t *testing.T, expected hash.HashSet, counts map[hash.Hash]int) {
	t.Helper()
	for h := range expected {
		require.Equal(t, 1, counts[h], "chunk %s", h)
	}
	require.Len(t, counts, len(expected), "something unreachable was kept")
}

func requireWithin(t *testing.T, what string, f func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- f() }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Fatalf("%s is deadlocked", what)
		return nil
	}
}

func TestRotateAllWriterSelection(t *testing.T) {
	ctx := context.Background()
	st, _, _ := openDAGStore(t, newTestDAG(1))
	defer st.Close()
	const none, some = chunks.IncrementalGCTablesDisabled, 1 << 20
	for _, c := range []struct {
		name             string
		config           chunks.GCConfig
		publish          bool
		standard, rotate bool
	}{
		{"Full", chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: some}, false, false, true},
		{"FullWithoutIncremental", chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: none}, false, true, false},
		{"FullPublishing", chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: some}, true, true, true},
		{"FullArchive", chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: some, ArchiveLevel: chunks.SimpleArchive}, false, true, true},
		{"Default", chunks.GCConfig{Mode: chunks.GCMode_Default, IncrementalFileSize: some}, false, true, true},
		{"DefaultPublishing", chunks.GCConfig{Mode: chunks.GCMode_Default, IncrementalFileSize: some}, true, true, true},
		{"DefaultWithoutIncremental", chunks.GCConfig{Mode: chunks.GCMode_Default, IncrementalFileSize: none}, true, true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			tmp := sinkTempDir(t)
			ms, err := st.MarkAndSweepChunks(ctx, dagAddrs, keepAll, st, c.config, c.publish)
			require.NoError(t, err)
			sweeper := ms.(*markAndSweeper)
			require.Equal(t, c.standard, sweeper.gcc != nil)
			require.Equal(t, c.rotate, sweeper.incrementalGcc != nil)
			require.Equal(t, c.rotate && !c.standard, sweeper.rotateAll)
			require.NoError(t, sweeper.Close(ctx))
			assertNoSinkFiles(t, tmp)
		})
	}
}

// TestRotateAllFullGC runs a full GC the way ValueStore does: with the store's
// keeper installed, and three calls to SaveHashes, the later ones for whatever
// turned up while the ones before were running.
func TestRotateAllFullGC(t *testing.T) {
	ctx := context.Background()
	for _, fileSize := range []uint64{1, 300, 2000, 1 << 30} {
		t.Run(fmt.Sprintf("FileSize%d", fileSize), func(t *testing.T) {
			tmp := sinkTempDir(t)
			for seed := int64(0); seed < 5; seed++ {
				d := newTestDAG(seed)
				st, dir, q := openDAGStore(t, d)

				var keptMu sync.Mutex
				kept := make(hash.HashSet)
				require.NoError(t, st.BeginGC(ctx, func(h hash.Hash) bool {
					keptMu.Lock()
					defer keptMu.Unlock()
					kept.Insert(h)
					return false
				}, chunks.GCMode_Full))

				ms, err := st.MarkAndSweepChunks(ctx, dagAddrs, keepAll, st, chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: fileSize}, false)
				require.NoError(t, err)
				sweeper := ms.(*markAndSweeper)

				// Not everything yet, and with roots which are also reached as
				// children of the others.
				roots := hash.NewHashSet(d.levels[3][0], d.levels[2][1], d.levels[1][0], d.levels[0][5])
				require.NoError(t, requireWithin(t, "SaveHashes", func() error { return sweeper.SaveHashes(ctx, roots) }))

				// Reads during the walk go through the keeper. Some of these
				// have been written, some have not, and one is otherwise dead.
				saved := d.hashes()
				for _, h := range []hash.Hash{d.levels[3][0], d.levels[3][1], d.levels[0][5], d.levels[0][6], d.garbage[0].Hash()} {
					c, err := st.Get(ctx, h)
					require.NoError(t, err)
					require.False(t, c.IsEmpty())
				}
				saved.Insert(d.garbage[0].Hash())
				require.Len(t, kept, 5)
				require.NoError(t, requireWithin(t, "SaveHashes", func() error { return sweeper.SaveHashes(ctx, kept) }))
				require.NoError(t, requireWithin(t, "SaveHashes", func() error {
					return sweeper.SaveHashes(ctx, hash.NewHashSet(d.root, d.levels[3][0], d.levels[1][0]))
				}))
				require.Empty(t, sweeper.visited, "chunks are being tracked twice")

				fin, err := sweeper.Finalize(ctx)
				require.NoError(t, err)
				require.NoError(t, sweeper.Close(ctx))
				specs := fin.(gcFinalizer).specs
				require.Len(t, fin.(gcFinalizer).srcs, len(specs))
				requireStoredOnce(t, saved, physicalChunks(t, dir, specs))
				switch fileSize {
				case 1:
					require.Len(t, specs, len(saved))
				case 1 << 30:
					require.Len(t, specs, 1)
				default:
					require.Greater(t, len(specs), 1)
					require.Less(t, len(specs), len(saved))
				}

				// Nothing refers to these files yet but the finalizer.
				require.NoError(t, st.PruneTableFiles(ctx))
				require.NoError(t, fin.SwapChunksInStore(ctx))
				require.NoError(t, fin.Close())
				st.EndGC(chunks.GCMode_Full)
				require.NoError(t, st.PruneTableFiles(ctx))
				require.NoError(t, st.Close())
				require.Zero(t, q.Usage(), "leaked chunk sources")
				assertNoSinkFiles(t, tmp)

				requireStoredOnce(t, saved, physicalChunks(t, dir, readManifestSpecs(t, ctx, dir)))
				contents := map[hash.Hash][]byte{d.garbage[0].Hash(): d.garbage[0].Data()}
				for h, c := range d.live {
					contents[h] = c.Data()
				}
				verifyAllChunksReadable(t, ctx, dir, contents)
			}
		})
	}
}

// In a generational store the old generation's files are added to its manifest
// before the new generation is walked, which then skips whatever they hold.
func TestRotateAllGenerationalFullGC(t *testing.T) {
	ctx := context.Background()
	d := newTestDAG(7)
	newGen, newDir, newQ := openDAGStore(t, d)
	oldDir, oldQ := makeInitializedLocalDir(t), NewUnlimitedMemQuotaProvider()
	oldGen, err := NewLocalStore(ctx, constants.FormatDoltString, oldDir, defaultMemTableSize, oldQ, false)
	require.NoError(t, err)
	gcs := NewGenerationalCS(oldGen, newGen, nil)
	config := chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: 300}

	sweep := func(dest *NomsBlockStore, filter chunks.HasManyFunc, roots ...hash.Hash) chunks.GCFinalizer {
		ms, err := gcs.MarkAndSweepChunks(ctx, dagAddrs, filter, dest, config, false)
		require.NoError(t, err)
		require.True(t, ms.(*markAndSweeper).rotateAll)
		require.NoError(t, requireWithin(t, "SaveHashes", func() error { return ms.SaveHashes(ctx, hash.NewHashSet(roots...)) }))
		fin, err := ms.Finalize(ctx)
		require.NoError(t, err)
		require.NoError(t, ms.Close(ctx))
		return fin
	}

	oldFin := sweep(oldGen, keepAll, d.levels[2][0], d.levels[3][1])
	inOld, err := oldFin.AddChunksToStore(ctx)
	require.NoError(t, err)
	query := d.hashes()
	absent, err := inOld(ctx, query)
	require.NoError(t, err)
	require.NotEmpty(t, absent)
	require.Less(t, len(absent), len(query))
	require.Equal(t, d.hashes(), query, "the filter must not modify what it is asked about")

	newFin := sweep(newGen, inOld, d.root)
	require.NoError(t, newFin.SwapChunksInStore(ctx))
	require.NoError(t, oldFin.SwapChunksInStore(ctx))
	require.NoError(t, newFin.Close())
	require.NoError(t, oldFin.Close())
	require.NoError(t, gcs.PruneTableFiles(ctx))
	for h, c := range d.live {
		got, err := gcs.Get(ctx, h)
		require.NoError(t, err)
		require.Equal(t, c.Data(), got.Data())
	}
	require.NoError(t, gcs.Close())
	require.Zero(t, newQ.Usage())
	require.Zero(t, oldQ.Usage())

	counts := physicalChunks(t, newDir, readManifestSpecs(t, ctx, newDir))
	for h, n := range physicalChunks(t, oldDir, readManifestSpecs(t, ctx, oldDir)) {
		counts[h] += n
	}
	requireStoredOnce(t, d.hashes(), counts)
}

// Files which are published as they are finished must stay leaf-only. They are
// also finished by replacing the tables of the very store being read, which must
// not wait for a read that is itself waiting to start another file.
func TestRotatingGCPublishingLeafOnlyWithoutDeadlock(t *testing.T) {
	ctx := context.Background()
	d := newTestDAG(3)
	st, dir, q := openDAGStore(t, d)
	before := toSpecSet(readManifestSpecs(t, ctx, dir))

	ms, err := st.MarkAndSweepChunks(ctx, dagAddrs, keepAll, st, chunks.GCConfig{Mode: chunks.GCMode_Default, IncrementalFileSize: 1}, true)
	require.NoError(t, err)
	sweeper := ms.(*markAndSweeper)
	require.False(t, sweeper.rotateAll)

	// All of the leaves come out of one batch of reads, and each rotates.
	require.NoError(t, requireWithin(t, "SaveHashes", func() error { return sweeper.SaveHashes(ctx, d.leaves) }))
	require.NoError(t, requireWithin(t, "SaveHashes", func() error { return sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)) }))
	require.Len(t, sweeper.visited, len(d.live)-len(d.leaves))
	require.NoError(t, sweeper.incrementalGcc.waitForPendingChunkFiles())

	var published []tableSpec
	for _, spec := range readManifestSpecs(t, ctx, dir) {
		if _, ok := before[spec.name]; !ok {
			published = append(published, spec)
		}
	}
	requireStoredOnce(t, d.leaves, physicalChunks(t, dir, published))

	fin, err := sweeper.Finalize(ctx)
	require.NoError(t, err)
	require.NoError(t, sweeper.Close(ctx))
	requireStoredOnce(t, d.hashes(), physicalChunks(t, dir, fin.(gcFinalizer).specs))
	require.NoError(t, fin.SwapChunksInStore(ctx))
	require.NoError(t, fin.Close())
	require.NoError(t, st.Close())
	require.Zero(t, q.Usage())
}

func TestRotatingGCCopierConcurrencyLimit(t *testing.T) {
	st, _, _ := openDAGStore(t, newTestDAG(1))
	defer st.Close()
	for _, publish := range []bool{false, true} {
		t.Run(fmt.Sprintf("Publish=%v", publish), func(t *testing.T) {
			gcc, err := newRotatingGCCopier(chunks.NoArchive, st.persister.(tableFilePersister), st, 1, publish)
			require.NoError(t, err)
			defer gcc.cancel(context.Background())
			release := make(chan struct{})
			defer close(release)
			wait := func() error { <-release; return nil }
			require.True(t, gcc.eg.TryGo(wait))
			require.Equal(t, publish, gcc.eg.TryGo(wait))
		})
	}
}

// sizedWriter claims every chunk took up |n| bytes.
type sizedWriter struct {
	GenericTableWriter
	n uint32
}

func (w sizedWriter) AddChunk(ToChunker) (uint32, error) { return w.n, nil }

func TestRotatingGCCopierCountsBytesWritten(t *testing.T) {
	c := ChunkToCompressedChunk(chunks.NewChunk([]byte("some data")))
	require.NotEqual(t, uint32(1000), c.CompressedSize())
	for level, expected := range map[chunks.GCArchiveLevel]uint64{
		chunks.NoArchive:     1000,
		chunks.SimpleArchive: uint64(c.CompressedSize()),
	} {
		gcc := &rotatingGCCopier{
			gcCopier:     gcCopier{writer: sizedWriter{n: 1000}},
			archiveLevel: level,
			maxFileSize:  1 << 20,
			seenChunks:   make(hash.HashSet),
		}
		require.NoError(t, gcc.addChunk(context.Background(), c))
		require.Equal(t, expected, gcc.bytesWritten)
	}
}

// failingWriter fails after |left| more chunks.
type failingWriter struct {
	GenericTableWriter
	left int
	err  error
}

func (w *failingWriter) AddChunk(tc ToChunker) (uint32, error) {
	if w.left == 0 {
		return 0, w.err
	}
	w.left--
	return w.GenericTableWriter.AddChunk(tc)
}

// However a GC ends early, it has to put everything back as it found it.
func TestRotateAllAbandoned(t *testing.T) {
	ctx := context.Background()
	const fileSize = 300
	errWrite := errors.New("injected write failure")

	for _, c := range []struct {
		name     string
		fileSize uint64
		setup    func(t *testing.T, sweeper *markAndSweeper)
		check    func(t *testing.T, err error)
	}{
		{"Cancel", fileSize, func(*testing.T, *markAndSweeper) {}, func(t *testing.T, err error) { require.NoError(t, err) }},
		{"WriteError", 1 << 30, func(_ *testing.T, sweeper *markAndSweeper) {
			gcc := sweeper.incrementalGcc
			gcc.writer = &failingWriter{gcc.writer, 10, errWrite}
		}, func(t *testing.T, err error) { require.ErrorIs(t, err, errWrite) }},
		{"ReplacementWriterError", fileSize, func(t *testing.T, _ *markAndSweeper) {
			// The first writer is already open. No other can be.
			tempfiles.MovableTempFileProvider = tempfiles.NewTempFileProviderAt(filepath.Join(t.TempDir(), "missing"))
		}, func(t *testing.T, err error) { require.ErrorIs(t, err, os.ErrNotExist) }},
		{"AbortAfterFile", fileSize, func(t *testing.T, _ *markAndSweeper) {
			t.Setenv("DOLT_TEST_ABORT_GC_AFTER_INCREMENTAL_FILE_WRITE", "true")
		}, func(t *testing.T, err error) { require.ErrorContains(t, err, "GC aborting") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			tmp := sinkTempDir(t)
			d := newTestDAG(2)
			st, dir, q := openDAGStore(t, d)
			specs := readManifestSpecs(t, ctx, dir)

			ms, err := st.MarkAndSweepChunks(ctx, dagAddrs, keepAll, st, chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: c.fileSize}, false)
			require.NoError(t, err)
			sweeper := ms.(*markAndSweeper)
			require.True(t, sweeper.rotateAll)
			c.setup(t, sweeper)
			c.check(t, requireWithin(t, "SaveHashes", func() error { return sweeper.SaveHashes(ctx, hash.NewHashSet(d.root)) }))
			// Closing may repeat the error of a file which failed to finish.
			_ = requireWithin(t, "Close", func() error { return sweeper.Close(ctx) })
			require.NoError(t, sweeper.Close(ctx))
			assertNoSinkFiles(t, tmp)

			// Files which did get finished are only garbage.
			require.Equal(t, specs, readManifestSpecs(t, ctx, dir))
			require.NoError(t, st.PruneTableFiles(ctx))
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			tables := 0
			for _, e := range entries {
				if _, ok := hash.MaybeParse(strings.TrimSuffix(e.Name(), ArchiveFileSuffix)); ok {
					tables++
				}
			}
			require.Equal(t, len(specs), tables)
			require.NoError(t, st.Close())
			require.Zero(t, q.Usage())
			contents := make(map[hash.Hash][]byte)
			for h, c := range d.live {
				contents[h] = c.Data()
			}
			verifyAllChunksReadable(t, ctx, dir, contents)
		})
	}

	// The same abort, but coming from the last file, during Finalize.
	t.Run("AbortInFinalize", func(t *testing.T) {
		tmp := sinkTempDir(t)
		d := newTestDAG(2)
		st, _, q := openDAGStore(t, d)
		ms, err := st.MarkAndSweepChunks(ctx, dagAddrs, keepAll, st, chunks.GCConfig{Mode: chunks.GCMode_Full, IncrementalFileSize: 1 << 30}, false)
		require.NoError(t, err)
		require.NoError(t, ms.SaveHashes(ctx, hash.NewHashSet(d.root)))
		t.Setenv("DOLT_TEST_ABORT_GC_AFTER_INCREMENTAL_FILE_WRITE", "true")
		_, err = ms.Finalize(ctx)
		require.ErrorContains(t, err, "GC aborting")
		require.NoError(t, ms.Close(ctx))
		require.NoError(t, st.Close())
		require.Zero(t, q.Usage())
		assertNoSinkFiles(t, tmp)
	})
}
