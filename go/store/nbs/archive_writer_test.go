// Copyright 2025 Dolthub, Inc.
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
	"crypto/rand"
	"io"
	"io/fs"
	"math"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
)

func CountFilesInDir(t *testing.T, path string) int {
	cnt := 0
	err := fs.WalkDir(os.DirFS(path), ".", func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		cnt += 1
		return nil
	})
	require.NoError(t, err)
	return cnt
}

func TestArchiveStreamWriterRemove(t *testing.T) {
	t.Run("RemoveOnFinishedWriterRemovesFile", func(t *testing.T) {
		dir := t.TempDir()
		// Empty Dir -> 1 for "." found by WalkDir.
		require.Equal(t, 1, CountFilesInDir(t, dir))
		asw, err := NewArchiveStreamWriter(dir)
		require.NoError(t, err)
		contents := make([]byte, 1024)
		_, err = io.ReadFull(rand.Reader, contents)
		require.NoError(t, err)
		_, err = asw.AddChunk(ChunkToCompressedChunk(chunks.NewChunk(contents)))
		require.NoError(t, err)
		_, _, err = asw.Finish()
		require.NoError(t, err)
		rdr, err := asw.Reader()
		require.NoError(t, err)
		require.NoError(t, rdr.Close())
		err = asw.Remove()
		require.NoError(t, err)
		require.Equal(t, 1, CountFilesInDir(t, dir))
	})
	t.Run("CancelOnWriterRemovesFile", func(t *testing.T) {
		dir := t.TempDir()
		require.Equal(t, 1, CountFilesInDir(t, dir))
		asw, err := NewArchiveStreamWriter(dir)
		require.NoError(t, err)
		contents := make([]byte, 1024)
		_, err = io.ReadFull(rand.Reader, contents)
		require.NoError(t, err)
		_, err = asw.AddChunk(ChunkToCompressedChunk(chunks.NewChunk(contents)))
		require.NoError(t, err)
		err = asw.Cancel()
		require.NoError(t, err)
		require.Equal(t, 1, CountFilesInDir(t, dir))
	})
}

func TestArchiveStreamWriterCountsLargeChunks(t *testing.T) {
	require.Zero(t, totalLen())
	require.EqualValues(t, 5, totalLen(nil, make([]byte, 2), make([]byte, 3)))
	if math.MaxInt == math.MaxInt32 || maxAllocSize == math.MaxUint32 {
		t.Skip("there cannot be chunks like this")
	}

	// A dictionary and data of which each fits in a uint32, but not both.
	require.Equal(t, uint64(1<<32+7), totalLen(hugeBytes(math.MaxUint32), hugeBytes(8)))
	require.Equal(t, uint64(1<<32+7), totalLen(hugeBytes(8), hugeBytes(math.MaxUint32)))
	require.Equal(t, uint64(1<<33-2), totalLen(hugeBytes(math.MaxUint32), hugeBytes(math.MaxUint32)))

	asw, err := NewArchiveStreamWriter(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, asw.Cancel()) }()
	// This is only queued, and would fault if it was read.
	c := ChunkToCompressedChunk(chunks.NewChunk([]byte("some data")))
	c.FullCompressedChunk = hugeBytes(1<<32 + 7)
	n, err := asw.AddChunk(c)
	require.NoError(t, err)
	require.Equal(t, uint64(1<<32+7), n)
}

// What AddChunk returns adds up to what it wrote, once it does not queue chunks.
func TestArchiveStreamWriterCountsBytesWritten(t *testing.T) {
	ctx := context.Background()
	ar, hashes := createTestArchive(t, 42, [][]byte{[]byte("one chunk"), []byte("another chunk")}, "")
	asw, err := NewArchiveStreamWriter(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, asw.Cancel()) }()
	for _, h := range hashes {
		tc, err := ar.getAsToChunker(ctx, h, &Stats{})
		require.NoError(t, err)
		before := asw.writer.bytesWritten
		n, err := asw.AddChunk(tc)
		require.NoError(t, err)
		require.Positive(t, n)
		// The first one comes with the dictionary.
		require.Equal(t, asw.writer.bytesWritten-before, n)
	}
}
