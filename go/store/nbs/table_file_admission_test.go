// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/blobstore"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/constants"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

// writtenFile is a table file to add to a store.
type writtenFile struct {
	addr   hash.Hash
	name   string
	data   []byte
	chunks []chunks.Chunk
}

func newTableToAdd(t *testing.T, cs ...chunks.Chunk) writtenFile {
	t.Helper()
	name, data, _, err := WriteChunks(cs)
	require.NoError(t, err)
	return writtenFile{hash.Parse(name), name, data, cs}
}

func newArchiveToAdd(t *testing.T, cs ...chunks.Chunk) writtenFile {
	t.Helper()
	wr, err := NewArchiveStreamWriter(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, wr.Cancel()) }()
	for _, c := range cs {
		_, err = wr.AddChunk(ChunkToCompressedChunk(c))
		require.NoError(t, err)
	}
	_, name, err := wr.Finish()
	require.NoError(t, err)
	r, err := wr.Reader()
	require.NoError(t, err)
	defer r.Close()
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	return writtenFile{hash.Parse(strings.TrimSuffix(name, ArchiveFileSuffix)), name, data, cs}
}

// newEmptyTableToAdd returns a table file without chunks, which is only a footer.
func newEmptyTableToAdd(t *testing.T) writtenFile {
	t.Helper()
	data := make([]byte, footerSize)
	writeFooter(data, 0, 0)
	addr := hash.Of(nil) // the name is the hash of the suffixes
	return writtenFile{addr, addr.String(), data, nil}
}

func (f writtenFile) write(t *testing.T, st *NomsBlockStore) {
	t.Helper()
	pending, err := st.WriteTableFile(context.Background(), f.name, 0, len(f.chunks), nil, func() (io.ReadCloser, uint64, error) {
		return io.NopCloser(bytes.NewReader(f.data)), uint64(len(f.data)), nil
	})
	require.NoError(t, err)
	require.NoError(t, pending.Close())
}

// storesToReopen returns functions which open the same store every time.
func storesToReopen(t *testing.T) map[string]func(t *testing.T) *NomsBlockStore {
	ctx := context.Background()
	const nbf = constants.FormatDoltString
	q := NewUnlimitedMemQuotaProvider()
	t.Cleanup(func() { require.Zero(t, q.Usage()) })
	ret := make(map[string]func(t *testing.T) *NomsBlockStore)
	for name, mmapArchiveIndexes := range map[string]bool{"": false, "Mmap": true} {
		localDir, journalDir := t.TempDir(), t.TempDir()
		ret["Local"+name] = func(t *testing.T) *NomsBlockStore {
			st, err := NewLocalStore(ctx, nbf, localDir, defaultMemTableSize, q, mmapArchiveIndexes)
			require.NoError(t, err)
			return st
		}
		ret["Journal"+name] = func(t *testing.T) *NomsBlockStore {
			st, err := NewLocalJournalingStore(ctx, nbf, journalDir, q, mmapArchiveIndexes, nil)
			require.NoError(t, err)
			return st
		}
	}
	for name, spool := range map[string]bool{"": false, "Spooled": true} {
		bs := wholeBlobBlobstore{blobstore.NewInMemoryBlobstore(""), spool}
		ret["Blobstore"+name] = func(t *testing.T) *NomsBlockStore {
			st, err := NewBSStore(ctx, nbf, bs, defaultMemTableSize, q)
			require.NoError(t, err)
			return st
		}
		noConjoinBS := wholeBlobBlobstore{blobstore.NewInMemoryBlobstore(""), spool}
		ret["NoConjoinBlobstore"+name] = func(t *testing.T) *NomsBlockStore {
			st, err := NewNoConjoinBSStore(ctx, nbf, noConjoinBS, defaultMemTableSize, q)
			require.NoError(t, err)
			return st
		}
	}
	return ret
}

func requireHasChunks(t *testing.T, st *NomsBlockStore, cs ...chunks.Chunk) {
	t.Helper()
	for _, c := range cs {
		got, err := st.Get(context.Background(), c.Hash())
		require.NoError(t, err)
		require.Equal(t, c.Data(), got.Data())
	}
}

func persistedManifest(t *testing.T, st *NomsBlockStore) manifestContents {
	t.Helper()
	require.NoError(t, st.ensureLoad(context.Background()))
	_, contents, err := st.manifest.ParseIfExists(context.Background(), st.stats, nil)
	require.NoError(t, err)
	return contents
}

// manifestUpdates returns every way to add a table file with some number of chunks to the
// manifest of a store.
func manifestUpdates() map[string]func(*NomsBlockStore, hash.Hash, uint32) error {
	ctx := context.Background()
	return map[string]func(*NomsBlockStore, hash.Hash, uint32) error{
		"AddTableFilesToManifest": func(st *NomsBlockStore, h hash.Hash, n uint32) error {
			return st.AddTableFilesToManifest(ctx, map[string]int{h.String(): int(n)}, noopGetAddrs)
		},
		"UpdateManifest": func(st *NomsBlockStore, h hash.Hash, n uint32) error {
			_, err := st.UpdateManifest(ctx, map[hash.Hash]uint32{h: n})
			return err
		},
		"AppendAppendix": func(st *NomsBlockStore, h hash.Hash, n uint32) error {
			_, err := st.UpdateManifestWithAppendix(ctx, map[hash.Hash]uint32{h: n}, ManifestAppendixOption_Append)
			return err
		},
		"SetAppendix": func(st *NomsBlockStore, h hash.Hash, n uint32) error {
			_, err := st.UpdateManifestWithAppendix(ctx, map[hash.Hash]uint32{h: n}, ManifestAppendixOption_Set)
			return err
		},
	}
}

// No update may add a table file to the manifest with a number of chunks which it does
// not have: the store could not open it again.
func TestUpdateManifestChecksActualChunkCounts(t *testing.T) {
	files := map[string]func(*testing.T, ...chunks.Chunk) writtenFile{
		"Table":   newTableToAdd,
		"Archive": newArchiveToAdd,
	}
	const numChunks = 3
	for updateName, update := range manifestUpdates() {
		for fileName, newFile := range files {
			for storeName, open := range storesToReopen(t) {
				t.Run(updateName+"/"+fileName+"/"+storeName, func(t *testing.T) {
					st := open(t)
					defer func() { require.NoError(t, st.Close()) }()
					commitTestChunks(t, st, 2)
					f := newFile(t, chunks.NewChunk([]byte("a")), chunks.NewChunk([]byte("b")), chunks.NewChunk([]byte("c")))
					f.write(t, st)

					before, upstream := persistedManifest(t, st), st.upstream
					for _, n := range []uint32{0, 1, numChunks - 1, numChunks + 1, 1000} {
						require.Error(t, update(st, f.addr, n), "%d chunks", n)
						require.Equal(t, before, persistedManifest(t, st))
						require.Equal(t, upstream, st.upstream)
					}
					require.NoError(t, st.Close())
					st = open(t)
					require.Equal(t, before.specs, persistedManifest(t, st).specs)

					require.NoError(t, update(st, f.addr, numChunks))
					// Now it is cloned rather than opened.
					before = persistedManifest(t, st)
					for _, n := range []uint32{0, numChunks - 1, numChunks + 1} {
						require.ErrorIs(t, update(st, f.addr, n), errChunkCountMismatch)
						require.Equal(t, before, persistedManifest(t, st))
					}
					require.NoError(t, st.Close())
					st = open(t)
					require.Contains(t, persistedManifest(t, st).specs, tableSpec{f.addr, numChunks})
					requireHasChunks(t, st, f.chunks...)
				})
			}
		}
	}
}

// A store cannot commit if a table file in its manifest has no chunks.
func TestUpdateManifestThenCommit(t *testing.T) {
	files := map[string]func(*testing.T) writtenFile{
		"EmptyTable":   newEmptyTableToAdd,
		"EmptyArchive": func(t *testing.T) writtenFile { return newArchiveToAdd(t) },
		"Table":        func(t *testing.T) writtenFile { return newTableToAdd(t, chunks.NewChunk([]byte("a"))) },
		"Archive":      func(t *testing.T) writtenFile { return newArchiveToAdd(t, chunks.NewChunk([]byte("a"))) },
	}
	for updateName, update := range manifestUpdates() {
		for fileName, newFile := range files {
			for storeName, open := range storesToReopen(t) {
				t.Run(updateName+"/"+fileName+"/"+storeName, func(t *testing.T) {
					st := open(t)
					defer func() { require.NoError(t, st.Close()) }()
					commitTestChunks(t, st, 2)
					f := newFile(t)
					f.write(t, st)

					before, upstream := persistedManifest(t, st), st.upstream
					err := update(st, f.addr, uint32(len(f.chunks)))
					switch {
					case len(f.chunks) > 0:
						require.NoError(t, err)
						require.Contains(t, persistedManifest(t, st).specs, tableSpec{f.addr, uint32(len(f.chunks))})
					case updateName == "AddTableFilesToManifest":
						require.NoError(t, err)
					default:
						require.ErrorIs(t, err, errEmptyTableFile)
					}
					if len(f.chunks) == 0 {
						require.Equal(t, before, persistedManifest(t, st))
						require.Equal(t, upstream, st.upstream)
					}

					// makeChunkSet returns the same chunks every time.
					c := chunks.NewChunk([]byte("committed after the update"))
					require.NoError(t, st.Put(t.Context(), c, noopGetAddrs))
					last, err := st.Root(t.Context())
					require.NoError(t, err)
					ok, err := st.Commit(t.Context(), c.Hash(), last)
					require.NoError(t, err)
					require.True(t, ok)
					require.NoError(t, st.Close())
					st = open(t)
					requireHasChunks(t, st, append(f.chunks, c)...)
				})
			}
		}
	}
}

func TestAddTableFilesChecksChunkCountOfNovelTable(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	open := func() *NomsBlockStore {
		st, err := NewLocalStore(ctx, constants.FormatDoltString, dir, 1, NewUnlimitedMemQuotaProvider(), false)
		require.NoError(t, err)
		return st
	}
	st := open()
	defer func() { require.NoError(t, st.Close()) }()

	// The second chunk does not fit in the memtable with the first.
	first, second := chunks.NewChunk([]byte("1")), chunks.NewChunk([]byte("2"))
	require.NoError(t, st.Put(ctx, first, noopGetAddrs))
	require.NoError(t, st.Put(ctx, second, noopGetAddrs))
	require.Len(t, st.tables.novel, 1)
	require.Empty(t, st.tables.upstream)
	var novel hash.Hash
	for h := range st.tables.novel {
		novel = h
	}

	before, upstream := persistedManifest(t, st), st.upstream
	for _, n := range []int{0, 2} {
		err := st.AddTableFilesToManifest(ctx, map[string]int{novel.String(): n}, noopGetAddrs)
		require.ErrorIs(t, err, errChunkCountMismatch)
		require.Equal(t, before, persistedManifest(t, st))
		require.Equal(t, upstream, st.upstream)
	}
	reopened := open()
	require.Empty(t, reopened.upstream.specs)
	require.NoError(t, reopened.Close())

	require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{novel.String(): 1}, noopGetAddrs))
	ok, err := st.Commit(ctx, second.Hash(), hash.Hash{})
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, st.Close())
	st = open()
	requireHasChunks(t, st, first, second)
}

// The number of chunks of the journal changes all the time.
func TestUpdateManifestDoesNotCheckChunkCountOfJournal(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := openTestJournalingStore(t, dir)
	defer func() { require.NoError(t, st.Close()) }()
	added := commitTestChunks(t, st, 3)
	_, err := st.UpdateManifest(ctx, map[hash.Hash]uint32{journalAddr: 1})
	require.NoError(t, err)
	require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{chunks.JournalFileID: 100}, noopGetAddrs))
	require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{chunks.JournalFileID: 0}, noopGetAddrs))
	require.NoError(t, st.Close())
	st = openTestJournalingStore(t, dir)
	for _, c := range added {
		requireHasChunks(t, st, c)
	}
}

// Copying a store adds every file it has, and if the journal is empty then so is the
// archive made from it.
func TestAddTableFilesIgnoresEmptyFiles(t *testing.T) {
	ctx := context.Background()
	for name, open := range storesToReopen(t) {
		t.Run(name, func(t *testing.T) {
			st := open(t)
			defer func() { require.NoError(t, st.Close()) }()
			commitTestChunks(t, st, 1)
			empty := newArchiveToAdd(t)
			empty.write(t, st)
			before := persistedManifest(t, st)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{empty.addr.String(): 0}, noopGetAddrs))
			require.Equal(t, before, persistedManifest(t, st))

			f := newArchiveToAdd(t, chunks.NewChunk([]byte("not empty")))
			f.write(t, st)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{empty.addr.String(): 0, f.addr.String(): 1}, noopGetAddrs))
			specs := persistedManifest(t, st).specs
			require.Len(t, specs, len(before.specs)+1)
			require.Contains(t, specs, tableSpec{f.addr, 1})
		})
	}
}

// A manifest which already has an archive with 0 chunks can still be opened, and the
// store can be copied.
func TestAddTableFilesFromManifestWithoutChunkCount(t *testing.T) {
	ctx := context.Background()
	for name, open := range storesToReopen(t) {
		t.Run(name, func(t *testing.T) {
			st := open(t)
			defer func() { require.NoError(t, st.Close()) }()
			f := newArchiveToAdd(t, chunks.NewChunk([]byte("a")), chunks.NewChunk([]byte("b")))
			f.write(t, st)
			require.NoError(t, OverwriteStoreManifest(ctx, st, f.chunks[0].Hash(), map[hash.Hash]uint32{f.addr: 0}, nil))
			require.NoError(t, st.Close())

			st = open(t)
			requireHasChunks(t, st, f.chunks...)
			sources, err := st.Sources(ctx)
			require.NoError(t, err)
			require.Len(t, sources.TableFiles, 1)
			require.Equal(t, len(f.chunks), sources.TableFiles[0].NumChunks())
		})
	}
}

func TestMmapIndexOfEmptyArchive(t *testing.T) {
	ctx := context.Background()
	f := newArchiveToAdd(t)
	path := filepath.Join(t.TempDir(), f.name)
	require.NoError(t, os.WriteFile(path, f.data, 0o600))
	rd, err := newFileReaderAt(path, true)
	require.NoError(t, err)
	defer rd.Close()
	ar, err := newArchiveReader(ctx, rd, f.addr, uint64(len(f.data)), NewUnlimitedMemQuotaProvider(), openOpts{deepValidate: true}, &Stats{})
	require.NoError(t, err)
	idx := ar.indexReader
	require.IsType(t, &mmapIndexReader{}, idx)
	require.Nil(t, idx.(*mmapIndexReader).data)

	for _, h := range []hash.Hash{{}, hash.Of([]byte("a"))} {
		require.False(t, ar.has(h))
		data, err := ar.get(ctx, h, &Stats{})
		require.NoError(t, err)
		require.Nil(t, data)
	}
	require.Zero(t, idx.getNumChunks())
	for _, i := range []uint32{0, 1, math.MaxUint32} {
		require.Zero(t, idx.getPrefix(i))
		require.Zero(t, idx.getSpanIndex(i))
		require.Zero(t, idx.getSuffix(i))
		dict, data := idx.getChunkRef(i)
		require.Zero(t, dict)
		require.Zero(t, data)
	}

	cloned, err := idx.clone()
	require.NoError(t, err)
	require.NoError(t, idx.Close())
	require.NoError(t, cloned.Close())
}

// A table file which is too small to have an index of that many chunks is not written.
func TestWriteTableFileChecksChunkCount(t *testing.T) {
	ctx := context.Background()
	f := newTableToAdd(t, chunks.NewChunk([]byte("short")))
	size := uint64(len(f.data))
	require.Greater(t, indexSize(2)+footerSize, size)
	for name, open := range storesToReopen(t) {
		t.Run(name, func(t *testing.T) {
			st := open(t)
			defer func() { require.NoError(t, st.Close()) }()
			for _, n := range []int{2, 1000, math.MaxInt32} {
				_, err := st.WriteTableFile(ctx, f.name, 0, n, nil, func() (io.ReadCloser, uint64, error) {
					return io.NopCloser(bytes.NewReader(f.data)), size, nil
				})
				require.ErrorIs(t, err, ErrCorruptTableIndex)
				ok, _, err := st.persister.Exists(ctx, f.name, 1, &Stats{})
				require.NoError(t, err)
				require.False(t, ok)
			}
			f.write(t, st)
			require.NoError(t, st.AddTableFilesToManifest(ctx, map[string]int{f.name: 1}, noopGetAddrs))
			requireHasChunks(t, st, f.chunks...)
		})
	}
}
