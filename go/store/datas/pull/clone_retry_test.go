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

// store/types depends on go-mysql-server, which does not compile where an int has
// 32 bits. Keep tests which need it out of the other files, so that those do.

//go:build !386 && !arm && !mips && !mipsle

package pull

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
	"github.com/nustiueudinastea/dolt/go/store/nbs"
	"github.com/nustiueudinastea/dolt/go/store/types"
	"github.com/nustiueudinastea/dolt/go/store/util/clienttest"
)

type failOnceTableFile struct {
	chunks.TableFile
	once        *sync.Once
	onFirstFail func() error
}

func (f *failOnceTableFile) IsExactCommittedJournal() bool {
	if ej, ok := f.TableFile.(chunks.ExactJournalTableFile); ok {
		return ej.IsExactCommittedJournal()
	}
	return false
}

func (f *failOnceTableFile) Open(ctx context.Context) (io.ReadCloser, uint64, error) {
	var injected error
	f.once.Do(func() {
		if f.onFirstFail != nil {
			if err := f.onFirstFail(); err != nil {
				injected = err
				return
			}
		}
		injected = errors.New("injected transient journal download failure")
	})
	if injected != nil {
		return nil, 0, injected
	}
	return f.TableFile.Open(ctx)
}

type failFirstJournalCloneSource struct {
	*nbs.NomsBlockStore
	once        sync.Once
	onFirstFail func() error
}

func (s *failFirstJournalCloneSource) Sources(ctx context.Context) (chunks.TableFileSources, error) {
	srcs, err := s.NomsBlockStore.Sources(ctx)
	if err != nil {
		return chunks.TableFileSources{}, err
	}
	wrapped := make([]chunks.TableFile, len(srcs.TableFiles))
	for i, tf := range srcs.TableFiles {
		if tf.FileID() == chunks.JournalFileID {
			wrapped[i] = &failOnceTableFile{
				TableFile:   tf,
				once:        &s.once,
				onFirstFail: s.onFirstFail,
			}
		} else {
			wrapped[i] = tf
		}
	}
	srcs.TableFiles = wrapped
	return srcs, nil
}

func noopInsertAddrs(_ chunks.Chunk) chunks.InsertAddrsCb {
	return func(context.Context, hash.HashSet, chunks.PendingRefExists) error {
		return nil
	}
}

func writeSingleChunkArchive(t *testing.T, ctx context.Context, dst *nbs.NomsBlockStore, c chunks.Chunk) (fileID string) {
	t.Helper()
	w, err := nbs.NewArchiveStreamWriter(t.TempDir())
	require.NoError(t, err)
	defer w.Cancel()
	_, err = w.AddChunk(nbs.ChunkToCompressedChunk(c))
	require.NoError(t, err)
	_, name, err := w.Finish()
	require.NoError(t, err)
	splitOff, err := w.ChunkDataLength()
	require.NoError(t, err)
	pending, err := dst.WriteTableFile(ctx, name, splitOff, w.ChunkCount(), w.GetMD5(), func() (io.ReadCloser, uint64, error) {
		r, err := w.Reader()
		if err != nil {
			return nil, 0, err
		}
		return r, w.FullLength(), nil
	})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, pending.Close())
	}()
	id := strings.TrimSuffix(name, nbs.ArchiveFileSuffix)
	require.NoError(t, dst.AddTableFilesToManifest(ctx, map[string]int{id: w.ChunkCount()}, noopInsertAddrs))
	return id
}

func TestCloneRetryPreservesPinnedJournalSnapshot(t *testing.T) {
	ctx := context.Background()
	nbf := types.Format_DOLT.VersionString()

	t.Run("retry_does_not_mix_newer_journal_with_original_table_list", func(t *testing.T) {
		srcDir := t.TempDir()
		sinkDir := t.TempDir()
		qSrc := nbs.NewUnlimitedMemQuotaProvider()
		qSink := nbs.NewUnlimitedMemQuotaProvider()

		src, err := nbs.NewLocalJournalingStore(ctx, nbf, srcDir, qSrc, false, nbs.JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, src.Close())
			require.Equal(t, uint64(0), qSrc.Usage())
		}()

		sink, err := nbs.NewLocalStore(ctx, nbf, sinkDir, clienttest.DefaultMemTableSize, qSink, false)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, sink.Close())
			require.Equal(t, uint64(0), qSink.Usage())
		}()

		cA := chunks.NewChunk([]byte("clone-retry-root-A"))
		require.NoError(t, src.Put(ctx, cA, noopInsertAddrs))
		ok, err := src.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		cB := chunks.NewChunk([]byte("clone-retry-table-B"))
		cC := chunks.NewChunk([]byte("clone-retry-journal-C"))

		wrappedSrc := &failFirstJournalCloneSource{
			NomsBlockStore: src,
			onFirstFail: func() error {
				// Between the initial Sources() and the clone retry, import table T
				// containing B and commit C -> B into the live journal.
				writeSingleChunkArchive(t, ctx, src, cB)
				if err := src.Put(ctx, cC, func(chunks.Chunk) chunks.InsertAddrsCb {
					return func(_ context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
						addrs.Insert(cB.Hash())
						return nil
					}
				}); err != nil {
					return err
				}
				committed, err := src.Commit(ctx, cC.Hash(), cA.Hash())
				if err != nil {
					return err
				}
				if !committed {
					return errors.New("failed to commit C on source")
				}
				return nil
			},
		}

		err = Clone(ctx, wrappedSrc, sink, noopInsertAddrs, t.TempDir(), nil)
		require.NoError(t, err)

		sinkRoot, err := sink.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), sinkRoot)

		hasA, err := sink.Has(ctx, cA.Hash())
		require.NoError(t, err)
		require.True(t, hasA)

		hasB, err := sink.Has(ctx, cB.Hash())
		require.NoError(t, err)
		require.False(t, hasB)

		hasC, err := sink.Has(ctx, cC.Hash())
		require.NoError(t, err)
		require.False(t, hasC, "clone retry must not import newer journal chunk C whose child table B was omitted from desiredFiles")

		ok, err = sink.Commit(ctx, cC.Hash(), cA.Hash())
		require.ErrorIs(t, err, nbs.ErrDanglingRef)
		require.False(t, ok)
	})

	t.Run("retry_fails_closed_after_gc_retires_and_replaces_journal", func(t *testing.T) {
		srcDir := t.TempDir()
		sinkDir := t.TempDir()
		qSrc := nbs.NewUnlimitedMemQuotaProvider()
		qSink := nbs.NewUnlimitedMemQuotaProvider()

		src, err := nbs.NewLocalJournalingStore(ctx, nbf, srcDir, qSrc, false, nbs.JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, src.Close())
			require.Equal(t, uint64(0), qSrc.Usage())
		}()

		sink, err := nbs.NewLocalStore(ctx, nbf, sinkDir, clienttest.DefaultMemTableSize, qSink, false)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, sink.Close())
			require.Equal(t, uint64(0), qSink.Usage())
		}()

		cA := chunks.NewChunk([]byte("clone-gc-retry-root-A"))
		require.NoError(t, src.Put(ctx, cA, noopInsertAddrs))
		ok, err := src.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		cB := chunks.NewChunk([]byte("clone-gc-retry-table-B"))
		cC := chunks.NewChunk([]byte("clone-gc-retry-new-journal-C"))

		wrappedSrc := &failFirstJournalCloneSource{
			NomsBlockStore: src,
			onFirstFail: func() error {
				// Run GC retiring the original chunk_journal, then import B and commit
				// C -> B into a replacement chunk_journal.
				if err := src.BeginGC(ctx, func(hash.Hash) bool { return false }, chunks.GCMode_Full); err != nil {
					return err
				}
				sweeper, err := src.MarkAndSweepChunks(ctx, func(chunks.Chunk, func(hash.Hash) error) error {
					return nil
				}, func(ctx context.Context, hashes hash.HashSet) (hash.HashSet, error) {
					return hashes, nil
				}, src, chunks.GCConfig{Mode: chunks.GCMode_Full}, false)
				if err != nil {
					src.EndGC(chunks.GCMode_Full)
					return err
				}
				if err := sweeper.SaveHashes(ctx, hash.NewHashSet(cA.Hash())); err != nil {
					_ = sweeper.Close(ctx)
					src.EndGC(chunks.GCMode_Full)
					return err
				}
				fin, err := sweeper.Finalize(ctx)
				if err != nil {
					_ = sweeper.Close(ctx)
					src.EndGC(chunks.GCMode_Full)
					return err
				}
				swapErr := fin.SwapChunksInStore(ctx)
				finCloseErr := fin.Close()
				swCloseErr := sweeper.Close(ctx)
				src.EndGC(chunks.GCMode_Full)
				if err := errors.Join(swapErr, finCloseErr, swCloseErr); err != nil {
					return err
				}

				writeSingleChunkArchive(t, ctx, src, cB)
				if err := src.Put(ctx, cC, func(chunks.Chunk) chunks.InsertAddrsCb {
					return func(_ context.Context, addrs hash.HashSet, _ chunks.PendingRefExists) error {
						addrs.Insert(cB.Hash())
						return nil
					}
				}); err != nil {
					return err
				}
				committed, err := src.Commit(ctx, cC.Hash(), cA.Hash())
				if err != nil {
					return err
				}
				if !committed {
					return errors.New("failed to commit C after GC")
				}
				return nil
			},
		}

		err = Clone(ctx, wrappedSrc, sink, noopInsertAddrs, t.TempDir(), nil)
		require.Error(t, err, "clone retry must fail closed after GC retires and replaces the original journal")

		hasC, err := sink.Has(ctx, cC.Hash())
		require.NoError(t, err)
		require.False(t, hasC)
	})

	t.Run("zero_length_record_in_committed_journal_fails_clone", func(t *testing.T) {
		srcDir := t.TempDir()
		sinkDir := t.TempDir()
		qSrc := nbs.NewUnlimitedMemQuotaProvider()
		qSink := nbs.NewUnlimitedMemQuotaProvider()

		src, err := nbs.NewLocalJournalingStore(ctx, nbf, srcDir, qSrc, false, nbs.JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, src.Close())
			require.Equal(t, uint64(0), qSrc.Usage())
		}()

		sink, err := nbs.NewLocalStore(ctx, nbf, sinkDir, clienttest.DefaultMemTableSize, qSink, false)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, sink.Close())
			require.Equal(t, uint64(0), qSink.Usage())
		}()

		cA := chunks.NewChunk([]byte("clone-zero-len-root-A"))
		require.NoError(t, src.Put(ctx, cA, noopInsertAddrs))
		ok, err := src.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// Capture exact committed journal length after A.
		srcsA, err := src.Sources(ctx)
		require.NoError(t, err)
		var offAfterA int64
		for _, tf := range srcsA.TableFiles {
			if tf.FileID() == chunks.JournalFileID {
				r, sz, err := tf.Open(ctx)
				require.NoError(t, err)
				require.NoError(t, r.Close())
				offAfterA = int64(sz)
			}
		}
		require.Greater(t, offAfterA, int64(0))

		cB := chunks.NewChunk([]byte("clone-zero-len-child-B"))
		require.NoError(t, src.Put(ctx, cB, noopInsertAddrs))
		ok, err = src.Commit(ctx, cB.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Move root back to cA (which precedes offAfterA), so a partial scan that
		// silently stopped at offAfterA would still find root cA and succeed at
		// sink.Commit(cA, empty)! Only an exact-length scan rejects this corruption.
		ok, err = src.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Zero out the 4-byte record length of the second record inside the
		// committed prefix so processJournalRecordsReader stops early without
		// invoking warningsCb; Clone MUST reject the partial scan!
		jf, err := os.OpenFile(filepath.Join(srcDir, chunks.JournalFileID), os.O_RDWR, 0)
		require.NoError(t, err)
		_, err = jf.WriteAt([]byte{0, 0, 0, 0}, offAfterA)
		require.NoError(t, err)
		require.NoError(t, jf.Close())

		err = Clone(ctx, src, sink, noopInsertAddrs, t.TempDir(), nil)
		require.Error(t, err, "Clone must fail when committed journal scan stops early on zero-length record")
		require.ErrorContains(t, err, "incomplete chunk journal scan")
	})

	t.Run("chunked_http_journal_unknown_length_clones_cleanly", func(t *testing.T) {
		srcDir := t.TempDir()
		sinkDir := t.TempDir()
		qSrc := nbs.NewUnlimitedMemQuotaProvider()
		qSink := nbs.NewUnlimitedMemQuotaProvider()

		src, err := nbs.NewLocalJournalingStore(ctx, nbf, srcDir, qSrc, false, nbs.JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, src.Close())
			require.Equal(t, uint64(0), qSrc.Usage())
		}()
		sink, err := nbs.NewLocalStore(ctx, nbf, sinkDir, clienttest.DefaultMemTableSize, qSink, false)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, sink.Close())
			require.Equal(t, uint64(0), qSink.Usage())
		}()

		cA := chunks.NewChunk([]byte("clone-chunked-http-A"))
		require.NoError(t, src.Put(ctx, cA, noopInsertAddrs))
		ok, err := src.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		wrappedSrc := &transformJournalSource{
			NomsBlockStore: src,
			wrapOpen: func(r io.ReadCloser, _ uint64) (io.ReadCloser, uint64) {
				// Simulate DoltRemoteTableFile.Open returning uint64(-1) for chunked HTTP.
				return r, math.MaxUint64
			},
		}
		require.NoError(t, Clone(ctx, wrappedSrc, sink, noopInsertAddrs, t.TempDir(), nil))
		gotRoot, err := sink.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), gotRoot)
	})

	t.Run("padded_journal_with_trailing_zeros_clones_cleanly", func(t *testing.T) {
		srcDir := t.TempDir()
		sinkDir := t.TempDir()
		qSrc := nbs.NewUnlimitedMemQuotaProvider()
		qSink := nbs.NewUnlimitedMemQuotaProvider()

		src, err := nbs.NewLocalJournalingStore(ctx, nbf, srcDir, qSrc, false, nbs.JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, src.Close())
			require.Equal(t, uint64(0), qSrc.Usage())
		}()
		sink, err := nbs.NewLocalStore(ctx, nbf, sinkDir, clienttest.DefaultMemTableSize, qSink, false)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, sink.Close())
			require.Equal(t, uint64(0), qSink.Usage())
		}()

		cA := chunks.NewChunk([]byte("clone-padded-http-A"))
		require.NoError(t, src.Put(ctx, cA, noopInsertAddrs))
		ok, err := src.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		pad := make([]byte, 4096)
		wrappedSrc := &transformJournalSource{
			NomsBlockStore: src,
			wrapOpen: func(r io.ReadCloser, sz uint64) (io.ReadCloser, uint64) {
				// Simulate remotesrv serving a Linux fallocate-padded journal file.
				return &combinedReadCloser{
					Reader: io.MultiReader(r, bytes.NewReader(pad)),
					Closer: r,
				}, sz + uint64(len(pad))
			},
		}
		require.NoError(t, Clone(ctx, wrappedSrc, sink, noopInsertAddrs, t.TempDir(), nil))
		gotRoot, err := sink.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), gotRoot)
	})

	t.Run("zeroed_entire_suffix_in_local_committed_journal_fails_clone", func(t *testing.T) {
		srcDir := t.TempDir()
		sinkDir := t.TempDir()
		qSrc := nbs.NewUnlimitedMemQuotaProvider()
		qSink := nbs.NewUnlimitedMemQuotaProvider()

		src, err := nbs.NewLocalJournalingStore(ctx, nbf, srcDir, qSrc, false, nbs.JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, src.Close())
			require.Equal(t, uint64(0), qSrc.Usage())
		}()
		sink, err := nbs.NewLocalStore(ctx, nbf, sinkDir, clienttest.DefaultMemTableSize, qSink, false)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, sink.Close())
			require.Equal(t, uint64(0), qSink.Usage())
		}()

		cA := chunks.NewChunk([]byte("clone-zero-suffix-root-A"))
		require.NoError(t, src.Put(ctx, cA, noopInsertAddrs))
		ok, err := src.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		srcsA, err := src.Sources(ctx)
		require.NoError(t, err)
		var offAfterA int64
		for _, tf := range srcsA.TableFiles {
			if tf.FileID() == chunks.JournalFileID {
				r, sz, err := tf.Open(ctx)
				require.NoError(t, err)
				require.NoError(t, r.Close())
				offAfterA = int64(sz)
			}
		}
		require.Greater(t, offAfterA, int64(0))

		cB := chunks.NewChunk([]byte("clone-zero-suffix-child-B"))
		require.NoError(t, src.Put(ctx, cB, noopInsertAddrs))
		ok, err = src.Commit(ctx, cB.Hash(), cA.Hash())
		require.NoError(t, err)
		require.True(t, ok)
		ok, err = src.Commit(ctx, cA.Hash(), cB.Hash())
		require.NoError(t, err)
		require.True(t, ok)

		// Zero the ENTIRE suffix after offAfterA: total file size stays equal
		// to expectedEndOff, yet local pinned snapshots must reject trailing
		// zeros inside the committed boundary so chunk B is not silently omitted.
		jfPath := filepath.Join(srcDir, chunks.JournalFileID)
		info, err := os.Stat(jfPath)
		require.NoError(t, err)
		require.Greater(t, info.Size(), offAfterA)
		jf, err := os.OpenFile(jfPath, os.O_RDWR, 0)
		require.NoError(t, err)
		zeros := make([]byte, info.Size()-offAfterA)
		_, err = jf.WriteAt(zeros, offAfterA)
		require.NoError(t, err)
		require.NoError(t, jf.Close())

		err = Clone(ctx, src, sink, noopInsertAddrs, t.TempDir(), nil)
		require.Error(t, err, "Clone must reject zeroed suffix inside local committed journal snapshot")
		require.ErrorContains(t, err, "incomplete chunk journal scan")
	})

	t.Run("remote_non_pinned_journal_retry_refreshes_expired_url", func(t *testing.T) {
		srcDir := t.TempDir()
		sinkDir := t.TempDir()
		qSrc := nbs.NewUnlimitedMemQuotaProvider()
		qSink := nbs.NewUnlimitedMemQuotaProvider()

		src, err := nbs.NewLocalJournalingStore(ctx, nbf, srcDir, qSrc, false, nbs.JournalParserLoggingWarningsCb)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, src.Close())
			require.Equal(t, uint64(0), qSrc.Usage())
		}()
		sink, err := nbs.NewLocalStore(ctx, nbf, sinkDir, clienttest.DefaultMemTableSize, qSink, false)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, sink.Close())
			require.Equal(t, uint64(0), qSink.Usage())
		}()

		cA := chunks.NewChunk([]byte("clone-remote-refresh-A"))
		require.NoError(t, src.Put(ctx, cA, noopInsertAddrs))
		ok, err := src.Commit(ctx, cA.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		// First Sources() returns a non-pinned remote journal TableFile whose
		// URL always fails (expired); second Sources() returns a fresh working handle.
		remoteSrc := &expiringRemoteJournalSource{NomsBlockStore: src}
		require.NoError(t, Clone(ctx, remoteSrc, sink, noopInsertAddrs, t.TempDir(), nil))
		require.GreaterOrEqual(t, remoteSrc.sourcesCalls, 2, "retry must refresh non-pinned remote journal handle")
		gotRoot, err := sink.Root(ctx)
		require.NoError(t, err)
		require.Equal(t, cA.Hash(), gotRoot)
	})
}

type expiredRemoteJournalTF struct {
	chunks.TableFile
	expired bool
}

func (f *expiredRemoteJournalTF) Open(ctx context.Context) (io.ReadCloser, uint64, error) {
	if f.expired {
		return nil, 0, errors.New("403 signed remote journal URL expired")
	}
	return f.TableFile.Open(ctx)
}

type expiringRemoteJournalSource struct {
	*nbs.NomsBlockStore
	mu           sync.Mutex
	sourcesCalls int
}

func (s *expiringRemoteJournalSource) Sources(ctx context.Context) (chunks.TableFileSources, error) {
	s.mu.Lock()
	s.sourcesCalls++
	call := s.sourcesCalls
	s.mu.Unlock()
	srcs, err := s.NomsBlockStore.Sources(ctx)
	if err != nil {
		return chunks.TableFileSources{}, err
	}
	wrapped := make([]chunks.TableFile, len(srcs.TableFiles))
	for i, tf := range srcs.TableFiles {
		if tf.FileID() == chunks.JournalFileID {
			// Deliberately does NOT implement chunks.ExactJournalTableFile,
			// matching DoltRemoteTableFile.
			wrapped[i] = &expiredRemoteJournalTF{
				TableFile: tf,
				expired:   call == 1,
			}
		} else {
			wrapped[i] = tf
		}
	}
	srcs.TableFiles = wrapped
	return srcs, nil
}

type combinedReadCloser struct {
	io.Reader
	io.Closer
}

type transformJournalTF struct {
	chunks.TableFile
	wrapOpen func(io.ReadCloser, uint64) (io.ReadCloser, uint64)
}

func (f *transformJournalTF) Open(ctx context.Context) (io.ReadCloser, uint64, error) {
	r, sz, err := f.TableFile.Open(ctx)
	if err != nil {
		return nil, 0, err
	}
	r2, sz2 := f.wrapOpen(r, sz)
	return r2, sz2, nil
}

type transformJournalSource struct {
	*nbs.NomsBlockStore
	wrapOpen func(io.ReadCloser, uint64) (io.ReadCloser, uint64)
}

func (s *transformJournalSource) Sources(ctx context.Context) (chunks.TableFileSources, error) {
	srcs, err := s.NomsBlockStore.Sources(ctx)
	if err != nil {
		return chunks.TableFileSources{}, err
	}
	wrapped := make([]chunks.TableFile, len(srcs.TableFiles))
	for i, tf := range srcs.TableFiles {
		if tf.FileID() == chunks.JournalFileID {
			wrapped[i] = &transformJournalTF{TableFile: tf, wrapOpen: s.wrapOpen}
		} else {
			wrapped[i] = tf
		}
	}
	srcs.TableFiles = wrapped
	return srcs, nil
}
