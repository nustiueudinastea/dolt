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

package pull

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand"
	"slices"
	"sync/atomic"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/nbs"
)

// On 32-bit platforms, 64-bit atomics panic unless they are aligned to 8 bytes. A
// plain uint64 in a struct is only aligned to 4 there, while an atomic.Uint64, which
// these have to be for the test to compile, always is.
func TestPullCountersAligned(t *testing.T) {
	wr := NewPullTableFileWriter(PullTableFileWriterConfig{})
	s := &stats{wrStatsGetter: wr.GetStats}
	for name, counter := range map[string]*atomic.Uint64{
		"bufferedSendBytes":        &wr.bufferedSendBytes,
		"finishedSendBytes":        &wr.finishedSendBytes,
		"sendBytesPerSec":          &s.sendBytesPerSec,
		"fetchedSourceBytesPerSec": &s.fetchedSourceBytesPerSec,
		"totalSourceChunks":        &s.totalSourceChunks,
		"fetchedSourceChunks":      &s.fetchedSourceChunks,
		"fetchedSourceBytes":       &s.fetchedSourceBytes,
		"fetchedSourceCompBytes":   &s.fetchedSourceCompBytes,
	} {
		require.Zero(t, uintptr(unsafe.Pointer(counter))%8, name)
	}

	require.Zero(t, wr.GetStats())
	require.Zero(t, s.read())
	wr.bufferedSendBytes.Add(1)
	wr.finishedSendBytes.Add(2)
	s.sendBytesPerSec.Store(math.Float64bits(3.5))
	s.totalSourceChunks.Add(4)
	s.fetchedSourceChunks.Add(5)
	s.fetchedSourceBytes.Add(6)
	s.fetchedSourceBytesPerSec.Store(math.Float64bits(7.5))
	require.Equal(t, Stats{
		BufferedSendBytes:        1,
		FinishedSendBytes:        2,
		SendBytesPerSec:          3.5,
		TotalSourceChunks:        4,
		FetchedSourceChunks:      5,
		FetchedSourceBytes:       6,
		FetchedSourceBytesPerSec: 7.5,
	}, s.read())
}

// retryingDestStore reads |partial| bytes of every table file before it starts over
// and reads all of it.
type retryingDestStore struct {
	partial  int64
	manifest map[string]int
	// How many bytes the table files have.
	size uint64
}

func (s *retryingDestStore) WriteTableFile(_ context.Context, _ string, _ uint64, _ int, _ []byte, getRd func() (io.ReadCloser, uint64, error)) (io.Closer, error) {
	for _, limit := range []int64{s.partial, math.MaxInt64} {
		rd, size, err := getRd()
		if err != nil {
			return nil, err
		}
		n, err := io.Copy(io.Discard, io.LimitReader(rd, limit))
		if err = errors.Join(err, rd.Close()); err != nil {
			return nil, err
		}
		if limit == math.MaxInt64 {
			if uint64(n) != size {
				return nil, errors.New("table file does not have the size it should")
			}
			s.size += size
		}
	}
	return io.NopCloser(nil), nil
}

func (s *retryingDestStore) AddTableFilesToManifest(_ context.Context, files map[string]int, _ chunks.InsertAddrsCurry) error {
	s.manifest = files
	return nil
}

// limitedWriter is a GenericTableWriter for a format which can hold |room| more
// chunks. It counts them itself, since ChunkCount leaves out the queued ones.
type limitedWriter struct {
	nbs.GenericTableWriter
	room int
}

func (w *limitedWriter) Full() bool {
	return w.room == 0 || w.GenericTableWriter.Full()
}

func (w *limitedWriter) AddChunk(c nbs.ToChunker) (uint64, error) {
	if w.Full() {
		return 0, errors.New("table file is full")
	}
	w.room--
	return w.GenericTableWriter.AddChunk(c)
}

func TestPullTableFileWriterFull(t *testing.T) {
	for _, format := range []struct{ name, env string }{{"Archive", "1"}, {"Table", "0"}} {
		for _, c := range []struct {
			name   string
			chunks int
			want   []int
		}{
			{"Under", 2, []int{2}},
			// There is no empty file after the last full one.
			{"Exact", 6, []int{3, 3}},
			{"Over", 10, []int{1, 3, 3, 3}},
		} {
			t.Run(format.name+c.name, func(t *testing.T) {
				t.Setenv("DOLT_ARCHIVE_PULL_STREAMER", format.env)
				s := &retryingDestStore{partial: 10}
				wr := NewPullTableFileWriter(PullTableFileWriterConfig{
					ConcurrentUploads:    1,
					TargetFileSize:       math.MaxUint64,
					MaximumBufferedFiles: 1,
					TempDir:              t.TempDir(),
					DestStore:            s,
				})
				newWriter := wr.newWriter
				wr.newWriter = func() (nbs.GenericTableWriter, error) {
					w, err := newWriter()
					if err != nil {
						return nil, err
					}
					return &limitedWriter{w, 3}, nil
				}

				eg, ctx := errgroup.WithContext(context.Background())
				eg.Go(func() error {
					return wr.Run(ctx)
				})
				for i := range c.chunks {
					chk := chunks.NewChunk([]byte{'c', byte(i)})
					// If this fails, Run returns why.
					if wr.AddToChunker(ctx, nbs.ChunkToCompressedChunk(chk)) != nil {
						break
					}
				}
				wr.Close()
				require.NoError(t, eg.Wait())
				require.Equal(t, c.want, slices.Sorted(maps.Values(s.manifest)))
				require.Empty(t, sinkFiles(t, wr.cfg.TempDir))

				// What was sent before starting over counts as sent, and is buffered again.
				st := wr.GetStats()
				require.Equal(t, s.size+10*uint64(len(c.want)), st.FinishedSendBytes)
				require.Equal(t, st.FinishedSendBytes, st.BufferedSendBytes)
			})
		}
	}
}

// estimatingWriter adds up what the writer it wraps reports for its chunks.
type estimatingWriter struct {
	nbs.GenericTableWriter
	estimated *uint64
}

func (w estimatingWriter) AddChunk(c nbs.ToChunker) (uint64, error) {
	n, err := w.GenericTableWriter.AddChunk(c)
	*w.estimated += n
	return n, err
}

// The size of a table file is only known once it is finished. Until then, the
// snappy compressed size of its chunks is counted, which an archive does not keep if
// it has enough chunks to build a dictionary from.
func TestPullTableFileWriterReconcilesEstimate(t *testing.T) {
	// On its own, this does not compress.
	shared := make([]byte, 1000)
	rand.New(rand.NewSource(1)).Read(shared)
	similar := func(i int) []byte {
		return fmt.Appendf(nil, "%s %d", shared, i)
	}
	newArchive := func(dir string) (nbs.GenericTableWriter, error) { return nbs.NewArchiveStreamWriter(dir) }
	newTable := func(dir string) (nbs.GenericTableWriter, error) { return nbs.NewCmpChunkTableWriter(dir) }
	for _, c := range []struct {
		name          string
		newWriter     func(dir string) (nbs.GenericTableWriter, error)
		chunks        int
		chunksPerFile int
		partial       int64
		wantFiles     int
		wantSmaller   bool
	}{
		// The second file does not have enough chunks for a dictionary.
		{"ArchiveSmallerThenLarger", newArchive, 1010, 1000, 100, 2, true},
		{"ArchiveLarger", newArchive, 10, 10, 0, 1, false},
		{"ArchiveLargerRetry", newArchive, 10, 5, 100, 2, false},
		{"TableLarger", newTable, 10, 10, 0, 1, false},
		{"TableLargerRetry", newTable, 10, 5, 100, 2, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := &retryingDestStore{partial: c.partial}
			wr := NewPullTableFileWriter(PullTableFileWriterConfig{
				ConcurrentUploads:    1,
				TargetFileSize:       math.MaxUint64,
				MaximumBufferedFiles: 1,
				TempDir:              t.TempDir(),
				DestStore:            s,
			})
			var estimated uint64
			wr.newWriter = func() (nbs.GenericTableWriter, error) {
				w, err := c.newWriter(wr.cfg.TempDir)
				if err != nil {
					return nil, err
				}
				return estimatingWriter{&limitedWriter{w, c.chunksPerFile}, &estimated}, nil
			}

			eg, ctx := errgroup.WithContext(context.Background())
			eg.Go(func() error {
				return wr.Run(ctx)
			})
			for i := range c.chunks {
				// If this fails, Run returns why.
				if wr.AddToChunker(ctx, nbs.ChunkToCompressedChunk(chunks.NewChunk(similar(i)))) != nil {
					break
				}
			}
			wr.Close()
			require.NoError(t, eg.Wait())
			require.Len(t, s.manifest, c.wantFiles)
			if c.wantSmaller {
				require.Less(t, s.size, estimated)
			} else {
				require.Greater(t, s.size, estimated)
			}

			want := s.size + uint64(c.partial)*uint64(c.wantFiles)
			require.Equal(t, PullTableFileWriterStats{
				BufferedSendBytes: want,
				FinishedSendBytes: want,
			}, wr.GetStats())
		})
	}
}

func TestPullReconcileBufferedBytes(t *testing.T) {
	wr := NewPullTableFileWriter(PullTableFileWriterConfig{})
	// Of these, 100 are for another table file.
	wr.bufferedSendBytes.Store(100 + 50)
	wr.reconcileBufferedBytes(50, 50)
	require.EqualValues(t, 150, wr.GetStats().BufferedSendBytes)
	wr.reconcileBufferedBytes(50, 70)
	require.EqualValues(t, 170, wr.GetStats().BufferedSendBytes)
	wr.reconcileBufferedBytes(70, 1)
	require.EqualValues(t, 101, wr.GetStats().BufferedSendBytes)
	wr.reconcileBufferedBytes(101, 0)
	require.Zero(t, wr.GetStats().BufferedSendBytes)
}
