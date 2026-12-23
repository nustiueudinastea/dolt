// Copyright 2019 Dolthub, Inc.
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
	"crypto/md5"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"
	"unsafe"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

func TestBlockBufferTableSink(t *testing.T) {
	createSink := func() ByteSink {
		bs, err := NewBlockBufferByteSink(t.Context(), 128, NewUnlimitedMemQuotaProvider())
		require.NoError(t, err)
		return bs
	}

	suite.Run(t, &TableSinkSuite{createSink, t})
	suite.Run(t, &TableSinkBlockSizeSuite{createSink, 128, t})
}

func TestFixedBufferTableSink(t *testing.T) {
	createSink := func() ByteSink {
		return NewFixedBufferByteSink(make([]byte, 32*1024))
	}

	suite.Run(t, &TableSinkSuite{createSink, t})
}

func TestBufferedFileByteSink(t *testing.T) {
	createSink := func() ByteSink {
		sink, err := NewBufferedFileByteSink("", 4*1024, 16)
		require.NoError(t, err)

		return sink
	}

	suite.Run(t, &TableSinkSuite{createSink, t})
	suite.Run(t, &TableSinkBlockSizeSuite{createSink, 4 * 1024, t})

	// Regression test for dolt#11747, where Write dropped a block it was
	// replacing if that block had no spare capacity left.
	t.Run("ExactlyFullBlockIsNotDropped", func(t *testing.T) {
		const blockSize = 4 * 1024

		// A write of exactly |blockSize| fills its block on allocation,
		// independent of how the runtime rounds capacities.
		t.Run("WritesOfExactlyBlockSize", func(t *testing.T) {
			sink, err := NewBufferedFileByteSink(t.TempDir(), blockSize, 16)
			require.NoError(t, err)
			for i := 0; i < 3; i++ {
				_, err = sink.Write(make([]byte, blockSize))
				require.NoError(t, err)
			}
			assertSinkFileHoldsEverything(t, sink, 3*blockSize)
		})

		// The shape seen in the wild: a partial block, a write several
		// blocks long, then the footer's small writes.
		t.Run("OversizedWriteThenSmallWrite", func(t *testing.T) {
			for _, tail := range []int{0, 1, 1000, blockSize - 1} {
				for _, big := range []int{blockSize + 1, 2 * blockSize, 4*blockSize + tail, 16384 + tail} {
					sink, err := NewBufferedFileByteSink(t.TempDir(), blockSize, 16)
					require.NoError(t, err)
					_, err = sink.Write(make([]byte, tail))
					require.NoError(t, err)
					_, err = sink.Write(make([]byte, big))
					require.NoError(t, err)
					// The footer: chunk count, uncompressed size, magic.
					for _, n := range []int{4, 8, 8} {
						_, err = sink.Write(make([]byte, n))
						require.NoError(t, err)
					}
					assertSinkFileHoldsEverything(t, sink, tail+big+20)
				}
			}
		})
	})

	t.Run("ReaderTwice", func(t *testing.T) {
		sink, err := NewBufferedFileByteSink("", 4*1024, 16)
		require.NoError(t, err)
		_, err = sink.Write([]byte{1, 2, 3, 4})
		require.NoError(t, err)
		r, err := sink.Reader()
		require.NoError(t, err)
		require.NotNil(t, r)
		var readbytes [5]byte
		n, err := r.Read(readbytes[:])
		require.Equal(t, 4, n)
		require.True(t, bytes.Equal(readbytes[:4], []byte{1, 2, 3, 4}))
		r.Close()
		r, err = sink.Reader()
		require.NoError(t, err)
		require.NotNil(t, r)
		n, err = r.Read(readbytes[:])
		require.Equal(t, 4, n)
		require.True(t, bytes.Equal(readbytes[:4], []byte{1, 2, 3, 4}))
		r.Close()
	})
}

func TestBlockBufferByteSink(t *testing.T) {
	t.Run("Quota", func(t *testing.T) {
		t.Run("NoError", func(t *testing.T) {
			q := NewUnlimitedMemQuotaProvider()
			sink, err := NewBlockBufferByteSink(t.Context(), 4096, q)
			require.NoError(t, err)
			assert.Equal(t, uint64(4096), q.Usage())
			_, err = sink.Write(make([]byte, 4096))
			require.NoError(t, err)
			assert.Equal(t, uint64(4096), q.Usage())
			_, err = sink.Write(make([]byte, 4096))
			require.NoError(t, err)
			assert.Equal(t, uint64(8192), q.Usage())
			_, err = sink.Write(make([]byte, 0))
			require.NoError(t, err)
			assert.Equal(t, uint64(8192), q.Usage())
			_, err = sink.Write(make([]byte, 1))
			require.NoError(t, err)
			assert.Equal(t, uint64(12288), q.Usage())
			_, err = sink.Write(make([]byte, 4095))
			require.NoError(t, err)
			assert.Equal(t, uint64(12288), q.Usage())
			_, err = sink.Write(make([]byte, 65536))
			require.NoError(t, err)
			assert.Equal(t, uint64(77824), q.Usage())
			var buf bytes.Buffer
			err = sink.Flush(&buf)
			require.NoError(t, err)
			assert.Equal(t, uint64(77824), q.Usage())
			assert.Equal(t, 77824, buf.Len())
			sink.Close()
			assert.Equal(t, uint64(0), q.Usage())
		})
		t.Run("Error", func(t *testing.T) {
			t.Run("Init", func(t *testing.T) {
				q := &errorQuota{NewUnlimitedMemQuotaProvider(), 0}
				_, err := NewBlockBufferByteSink(t.Context(), 1, q)
				assert.Error(t, err)
				assert.Equal(t, uint64(0), q.Usage())
				q = &errorQuota{NewUnlimitedMemQuotaProvider(), 2048}
				_, err = NewBlockBufferByteSink(t.Context(), 4096, q)
				assert.Error(t, err)
				assert.Equal(t, uint64(0), q.Usage())
			})
			t.Run("AfterWrite", func(t *testing.T) {
				q := &errorQuota{NewUnlimitedMemQuotaProvider(), 8192}
				sink, err := NewBlockBufferByteSink(t.Context(), 4096, q)
				require.NoError(t, err)
				assert.Equal(t, uint64(4096), q.Usage())
				_, err = sink.Write(make([]byte, 4096))
				require.NoError(t, err)
				_, err = sink.Write(make([]byte, 2048))
				require.NoError(t, err)
				n, err := sink.Write(make([]byte, 4096))
				assert.Error(t, err)
				assert.Equal(t, 2048, n)
				assert.Equal(t, uint64(8192), q.Usage())
				n, err = sink.Write(make([]byte, 1))
				assert.Error(t, err)
				assert.Equal(t, 0, n)
				sink.Close()
				assert.Equal(t, uint64(0), q.Usage())
			})
		})
	})
}

type TableSinkSuite struct {
	sinkFactory func() ByteSink
	t           *testing.T
}

func (suite2 *TableSinkSuite) SetS(suite suite.TestingSuite) {}

var _ suite.TestingSuite = (*TableSinkSuite)(nil)

func (suite *TableSinkSuite) SetT(t *testing.T) {
	suite.t = t
}

func (suite *TableSinkSuite) T() *testing.T {
	return suite.t
}

func writeToSink(sink ByteSink) error {
	data := make([]byte, 64)
	for i := 0; i < 64; i++ {
		data[i] = byte(i)
	}

	for i := 0; i < 32; i++ {
		_, err := sink.Write(data)

		if err != nil {
			return err
		}
	}

	return nil
}

func verifyContents(t *testing.T, bytes []byte) {
	for i := 0; i < 64*32; i++ {
		assert.Equal(t, byte(i%64), bytes[i])
	}
}

func (suite *TableSinkSuite) TestWriteAndFlush() {
	sink := suite.sinkFactory()
	err := writeToSink(sink)
	require.NoError(suite.t, err)

	bb := bytes.NewBuffer(nil)
	err = sink.Flush(bb)
	require.NoError(suite.t, err)

	verifyContents(suite.t, bb.Bytes())
}

func (suite *TableSinkSuite) TestWriteAndFlushToFile() {
	sink := suite.sinkFactory()
	err := writeToSink(sink)
	require.NoError(suite.t, err)

	path := filepath.Join(os.TempDir(), uuid.New().String())
	err = sink.FlushToFile(path)
	require.NoError(suite.t, err)

	data, err := os.ReadFile(path)
	require.NoError(suite.t, err)

	verifyContents(suite.t, data)
}

// assertSinkFileHoldsEverything checks that every byte |sink| accepted reached
// its backing file. |sink.pos| counts what Write claimed, so comparing it
// against the file catches bytes Write never passed to the background writer.
func assertSinkFileHoldsEverything(t *testing.T, sink *BufferedFileByteSink, expected int) {
	t.Helper()
	require.NoError(t, sink.finish())
	require.Equal(t, uint64(expected), sink.pos, "sink did not accept every byte")
	stat, err := os.Stat(sink.path)
	require.NoError(t, err)
	require.Equal(t, int64(expected), stat.Size(), "sink lost %d bytes", expected-int(stat.Size()))
}

// sinkBlocks replays |writes| through a sink whose background writer is not
// running, and returns the blocks it handed off, including the partial one
// finish would hand off last. It checks that together they hold exactly the
// bytes which were written.
func sinkBlocks(t *testing.T, blockSize int, writes ...int) [][]byte {
	t.Helper()
	sink := &BufferedFileByteSink{blockSize: blockSize, writeCh: make(chan []byte, 1024)}
	var expected []byte
	for _, sz := range writes {
		src := make([]byte, sz)
		for i := range src {
			src[i] = byte((len(expected) + i) % 251)
		}
		expected = append(expected, src...)
		n, err := sink.Write(src)
		require.NoError(t, err)
		require.Equal(t, sz, n)
		require.Equal(t, uint64(len(expected)), sink.pos)
		// A write must never leave a full block behind: nothing downstream
		// distinguishes it from one which still has room.
		if sink.currentBlock != nil {
			require.Less(t, len(sink.currentBlock), cap(sink.currentBlock))
			require.NotEmpty(t, sink.currentBlock)
		}
		// Sinks copy, so callers are free to reuse their buffer.
		clear(src)
	}
	if sink.currentBlock != nil {
		sink.writeCh <- sink.currentBlock
	}
	close(sink.writeCh)
	var blocks [][]byte
	for b := range sink.writeCh {
		blocks = append(blocks, b)
	}
	require.True(t, bytes.Equal(expected, bytes.Join(blocks, nil)), "sink lost or corrupted bytes")
	return blocks
}

func TestBufferedFileByteSinkBlockSizes(t *testing.T) {
	const kb, mb = 1 << 10, 1 << 20
	const small, full = initialSinkBlockSize, defaultTableSinkBlockSize
	require.Equal(t, 64*kb, small)
	require.Equal(t, 2*mb, full)

	for _, c := range []struct {
		name      string
		blockSize int
		writes    []int
		caps      []int
	}{
		{"NoWrites", full, nil, nil},
		{"ZeroLengthWrites", full, []int{0, 0}, nil},
		{"ZeroLengthThenSmall", full, []int{0, 5, 0}, []int{small}},
		{"FirstBlockBoundaryMinusOne", full, []int{small - 1}, []int{small}},
		{"FirstBlockBoundary", full, []int{small}, []int{small}},
		{"FirstBlockBoundaryThenSmall", full, []int{small, 1}, []int{small, full}},
		{"FirstBlockBoundaryPlusOne", full, []int{small + 1}, []int{small, full}},
		{"FirstBlockFilledBySmallWrites", full, []int{small - 1, 1, 1}, []int{small, full}},
		{"BlockSizeMinusOne", full, []int{full - 1}, []int{small, full}},
		{"BlockSize", full, []int{full}, []int{full}},
		{"BlockSizePlusOne", full, []int{full + 1}, []int{full, full}},
		{"BlockSizeTwice", full, []int{full, full}, []int{full, full}},
		{"SecondBlockEndsFlush", full, []int{small, full}, []int{small, full}},
		{"Giant", full, []int{3*full + 17}, []int{full, full, full, full}},
		{"GiantEndsFlush", full, []int{3 * full}, []int{full, full, full}},
		{"GiantAfterSmall", full, []int{1, 3 * full}, []int{small, full, full, full}},
		{"BlockSizeBelowInitial", 4 * kb, []int{1, 4 * kb, 9 * kb}, []int{4 * kb, 4 * kb, 4 * kb, 4 * kb}},
		{"OneByteBlocks", 1, []int{3}, []int{1, 1, 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			blocks := sinkBlocks(t, c.blockSize, c.writes...)
			var caps []int
			for i, b := range blocks {
				caps = append(caps, cap(b))
				if i < len(blocks)-1 {
					require.Equal(t, cap(b), len(b), "block %d was handed off before it was full", i)
				}
			}
			require.Equal(t, c.caps, caps)

			// And the same writes through the real thing, down to the file.
			sink, err := NewBufferedFileByteSink(t.TempDir(), c.blockSize, 1)
			require.NoError(t, err)
			require.Nil(t, sink.currentBlock, "the first block must be allocated lazily")
			hashing := NewMD5HashingByteSink(sink)
			expected := md5.New()
			total := 0
			for _, sz := range c.writes {
				src := bytes.Repeat([]byte{byte(sz)}, sz)
				expected.Write(src)
				n, err := hashing.Write(src)
				require.NoError(t, err)
				require.Equal(t, sz, n)
				total += sz
			}
			assertSinkFileHoldsEverything(t, sink, total)
			require.Nil(t, sink.currentBlock, "finish must release the last block")
			require.Equal(t, uint64(total), hashing.Size())
			require.Equal(t, expected.Sum(nil), hashing.GetSum())
			data, err := os.ReadFile(sink.path)
			require.NoError(t, err)
			onDisk := md5.Sum(data)
			require.Equal(t, hashing.GetSum(), onDisk[:])
		})
	}
}

func TestBufferedFileByteSinkInvalidBlockSize(t *testing.T) {
	dir := sinkTempDir(t)
	for _, blockSize := range []int{0, -1} {
		_, err := NewBufferedFileByteSink("", blockSize, 4)
		require.Error(t, err)
	}
	assertNoSinkFiles(t, dir)
}

func TestBufferedFileByteSinkInvalidChannelSize(t *testing.T) {
	dir := sinkTempDir(t)
	_, err := NewBufferedFileByteSink("", 1024, -1)
	require.Error(t, err)
	assertNoSinkFiles(t, dir)

	// Without a queue every block is handed straight to the background writer.
	sink, err := NewBufferedFileByteSink("", 1024, 0)
	require.NoError(t, err)
	_, err = sink.Write(make([]byte, 5000))
	require.NoError(t, err)
	assertSinkFileHoldsEverything(t, sink, 5000)
}

// Sizes which cannot be allocated must be an error, rather than a panic from the
// constructor or from a later write.
func TestBufferedFileByteSinkUnaddressableSizes(t *testing.T) {
	dir := sinkTempDir(t)
	if uint64(math.MaxInt) > maxAllocSize {
		_, err := NewBufferedFileByteSink("", math.MaxInt, 4)
		require.Error(t, err)
	}
	for _, chBufferSize := range []int{
		math.MaxInt,
		math.MaxInt/3 + 1, // The size of the queue is 8 or 16 in an int.
		int(maxAllocSize / 24 * 2),
	} {
		_, err := NewBufferedFileByteSink("", 1024, chBufferSize)
		require.Error(t, err, chBufferSize)
	}
	assertNoSinkFiles(t, dir)

	const elemSize = int(unsafe.Sizeof([]byte(nil)))
	const limit = 100_000
	limitAllocSize(t, limit)
	most := (limit - chanHeaderAllowance) / elemSize
	require.NoError(t, checkSinkSizes(limit, most))
	require.Error(t, checkSinkSizes(limit+1, most))
	require.Error(t, checkSinkSizes(limit, most+1))
}

// Nothing is left to take what is written to a finished sink. It must not be
// dropped silently, nor wait forever for somebody to take it.
func TestBufferedFileByteSinkWriteAfterFinish(t *testing.T) {
	const blockSize = 1024
	for _, c := range []struct {
		name     string
		fail     bool
		expected error
	}{
		{"Finished", false, io.ErrClosedPipe},
		{"FailedToFinish", true, os.ErrClosed},
	} {
		t.Run(c.name, func(t *testing.T) {
			sinkTempDir(t)
			sink, err := NewBufferedFileByteSink("", blockSize, 1)
			require.NoError(t, err)
			hashing := NewMD5HashingByteSink(sink)
			_, err = hashing.Write([]byte("before"))
			require.NoError(t, err)
			if c.fail {
				require.NoError(t, sink.wr.Close())
				require.ErrorIs(t, sink.finish(), os.ErrClosed)
			} else {
				require.NoError(t, sink.finish())
			}

			sum := hashing.GetSum()
			for _, sz := range []int{1, blockSize - 1, blockSize, 3*blockSize + 1} {
				err := requireWithin(t, "Write", func() error {
					n, err := hashing.Write(make([]byte, sz))
					if n != 0 {
						t.Errorf("claims to have written %d bytes", n)
					}
					return err
				})
				require.ErrorIs(t, err, c.expected)
				require.Nil(t, sink.currentBlock)
				require.EqualValues(t, len("before"), sink.pos)
				require.EqualValues(t, len("before"), hashing.Size())
				require.Equal(t, sum, hashing.GetSum())
			}
			n, err := hashing.Write(nil)
			require.NoError(t, err)
			require.Zero(t, n)
		})
	}
}

// Once a write has failed the background writer has to keep draining, or the
// producer blocks forever on a queue which is now only a few blocks deep.
func TestBufferedFileByteSinkWriteErrorDrains(t *testing.T) {
	dir := sinkTempDir(t)
	const blockSize = 1024
	sink, err := NewBufferedFileByteSink("", blockSize, 1)
	require.NoError(t, err)
	tw := &CmpChunkTableWriter{sink: NewMD5HashingByteSink(sink), path: sink.path, maxChunks: maxTableChunks}

	// Every write the background writer makes from here on fails.
	require.NoError(t, sink.wr.Close())

	done := make(chan error, 1)
	go func() {
		_, err := sink.Write(make([]byte, 64*blockSize+1))
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("Write blocked behind a failed background writer")
	}

	require.ErrorIs(t, sink.finish(), os.ErrClosed)
	require.ErrorIs(t, sink.finish(), os.ErrClosed, "the first error must stick")
	require.ErrorIs(t, sink.Flush(io.Discard), os.ErrClosed)
	require.ErrorIs(t, sink.FlushToFile(filepath.Join(dir, "never")), os.ErrClosed)
	require.NoFileExists(t, filepath.Join(dir, "never"))

	require.ErrorIs(t, tw.Cancel(), os.ErrClosed)
	assertNoSinkFiles(t, dir)
	require.ErrorIs(t, tw.Cancel(), os.ErrClosed)
}

// TableSinkBlockSizeSuite exercises writes sized around a sink's block
// boundary, including ones larger than a whole block. TableSinkSuite writes 64
// bytes at a time, so it never splits a write across blocks.
type TableSinkBlockSizeSuite struct {
	sinkFactory func() ByteSink
	blockSize   int
	t           *testing.T
}

var _ suite.TestingSuite = (*TableSinkBlockSizeSuite)(nil)

func (suite *TableSinkBlockSizeSuite) SetS(s suite.TestingSuite) {}

func (suite *TableSinkBlockSizeSuite) SetT(t *testing.T) {
	suite.t = t
}

func (suite *TableSinkBlockSizeSuite) T() *testing.T {
	return suite.t
}

func (suite *TableSinkBlockSizeSuite) TestWritesSpanningBlocks() {
	bs := suite.blockSize
	sizes := []int{
		1, bs - 1, bs, bs + 1, 2 * bs, 2*bs + 1, 3 * bs, 7, 4*bs + 13, 8, 4, 8,
	}

	// A counter, so dropped or reordered bytes cannot go unnoticed.
	var expected []byte
	for _, sz := range sizes {
		block := make([]byte, sz)
		for i := range block {
			block[i] = byte(len(expected) + i)
		}
		expected = append(expected, block...)
	}

	sink := suite.sinkFactory()
	var written int
	for _, sz := range sizes {
		n, err := sink.Write(expected[written : written+sz])
		require.NoError(suite.t, err)
		require.Equal(suite.t, sz, n)
		written += sz
	}

	bb := bytes.NewBuffer(nil)
	require.NoError(suite.t, sink.Flush(bb))
	require.Equal(suite.t, len(expected), bb.Len(), "sink lost bytes")
	require.True(suite.t, bytes.Equal(expected, bb.Bytes()), "sink corrupted bytes")
}
