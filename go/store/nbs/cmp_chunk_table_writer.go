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
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"fmt"
	gohash "hash"
	"io"
	"io/fs"
	"math"
	"os"
	"sort"

	"github.com/golang/snappy"

	"github.com/dolthub/dolt/go/store/hash"
)

// GenericTableWriter is an interface for writing table files regardless of the output format
type GenericTableWriter interface {
	// Reader returns a reader for the table file as a stream.
	Reader() (io.ReadCloser, error)
	// Finish completed the writing of the table file and returns the calculated name of the table. Note that Finish
	// doesn't move the file, but it returns the name that the file should be moved to.
	// It also returns the additional bytes written to the table file. Those bytes are included in the ContentLength.
	Finish() (uint64, string, error)
	// ChunkCount returns the number of chunks written to the table file. This can be called before Finish to determine
	// if the maximum number of chunks has been reached.
	ChunkCount() int
	// Full returns whether the table file may have no room for another chunk, because of how many its format can
	// hold. However large a file is allowed to get, the next chunk has to go into a new one.
	Full() bool
	// AddChunk adds a chunk to the table file. The underlying implementation of ToChunker will probably be exploited
	// by implementors of GenericTableWriter so that their bytes can be efficiently written to the table file.
	//
	// The approximate number of bytes to write to storage is returned. This may be slightly larger than the actual number of
	// bytes written due to deferring of compression in the case of writing snappy compressed chunks to an archive writer.
	// This value should only be used for getting an estimate of the number of bytes to write to storage, not for the
	// precise number of bytes written. Definitely don't use this value for offsets or anything like that.
	//
	// If no error occurs, the number of bytes written to the store is returned.
	AddChunk(ToChunker) (uint64, error)
	// ChunkDataLentgh returns the number of bytes written which are specifically tracked data. It will not include
	// data written for the indexes of the storage files. The returned value is only valid after Finish is called.
	ChunkDataLength() (uint64, error)
	// FullLength returns the number of bytes written to the table file.
	FullLength() uint64
	// GetMD5 returns the MD5 hash of the table file. This can can only be called after Finish.
	GetMD5() []byte
	// Remove cleans up and artifacts created by the table writer. Called after everything else is done.
	Remove() error
	// Terminate the inprogress write and attempt to cleanup any resources.
	Cancel() error
	// FlushToFile writes the archive to disk. The input is the directory where the file should be written.
	FlushToFile(fullPath string) error
}

const defaultTableSinkBlockSize = 2 * 1024 * 1024

// defaultChBufferSize is how many full blocks can queue behind the one a
// BufferedFileByteSink is writing to disk. Each can be as large as
// defaultTableSinkBlockSize, so this bounds how much of a table file is held in
// memory when chunks are produced faster than the disk accepts them.
const defaultChBufferSize = 4

// ErrNotFinished is an error returned by a CmpChunkTableWriter when a call to Flush* is called before Finish is called
var ErrNotFinished = errors.New("not finished")

// ErrAlreadyFinished is an error returned if Finish is called more than once on a CmpChunkTableWriter
var ErrAlreadyFinished = errors.New("already Finished")

// ErrDuplicateChunkWritten is returned by Finish if the same chunk was given to the writer multiple times.
var ErrDuplicateChunkWritten = errors.New("duplicate chunks written")

// errTooManyTableChunks is returned instead of writing a table file with more
// chunks than its format can count.
var errTooManyTableChunks = errors.New("too many chunks for one table file")

// errEmptyChunk is returned instead of writing a chunk without any data.
var errEmptyChunk = errors.New("NBS blocks cannot be zero length")

// errTableRecordTooLarge is returned instead of writing a chunk record whose
// length does not fit in the index of a table file.
var errTableRecordTooLarge = errors.New("chunk record is too large for a table file")

// tableRecordLength returns |length| the way the index of a table file stores it.
func tableRecordLength(length uint64) (uint32, error) {
	if length > math.MaxUint32 {
		return 0, fmt.Errorf("%w: %d bytes", errTableRecordTooLarge, length)
	}
	return uint32(length), nil
}

// CmpChunkTableWriter writes CompressedChunks to a table file
type CmpChunkTableWriter struct {
	sink                  *HashingByteSink
	blockAddr             *hash.Hash
	path                  string
	prefixes              prefixIndexSlice
	chunkDataLength       uint64
	totalUncompressedData uint64
	// maxChunks is |maxTableChunks|, except in tests.
	maxChunks uint64
}

var _ GenericTableWriter = (*CmpChunkTableWriter)(nil)

// NewCmpChunkTableWriter creates a new CmpChunkTableWriter instance with a default ByteSink
func NewCmpChunkTableWriter(tempDir string) (*CmpChunkTableWriter, error) {
	s, err := NewBufferedFileByteSink(tempDir, defaultTableSinkBlockSize, defaultChBufferSize)
	if err != nil {
		return nil, err
	}

	return &CmpChunkTableWriter{
		sink:                  NewMD5HashingByteSink(s),
		chunkDataLength:       0,
		totalUncompressedData: 0,
		prefixes:              nil,
		blockAddr:             nil,
		path:                  s.path,
		maxChunks:             maxTableChunks,
	}, nil
}

func (tw *CmpChunkTableWriter) ChunkCount() int {
	return len(tw.prefixes)
}

// Full implements GenericTableWriter.
func (tw *CmpChunkTableWriter) Full() bool {
	return tw.checkCount(1) != nil
}

// checkCount returns an error unless there can be |newChunks| more in this file.
func (tw *CmpChunkTableWriter) checkCount(newChunks uint64) error {
	if n := uint64(len(tw.prefixes)) + newChunks; n > tw.maxChunks {
		return fmt.Errorf("%w: %d chunks", errTooManyTableChunks, n)
	}
	return nil
}

// Gets the size of the entire table file in bytes
func (tw *CmpChunkTableWriter) FullLength() uint64 {
	return tw.sink.Size()
}

// Gets the MD5 of the entire table file
func (tw *CmpChunkTableWriter) GetMD5() []byte {
	return tw.sink.GetSum()
}

// AddCmpChunk adds a compressed chunk
func (tw *CmpChunkTableWriter) AddChunk(tc ToChunker) (uint64, error) {
	if tc.IsGhost() {
		// Ghost chunks cannot be written to a table file. They should
		// always be filtered by the write processes before landing
		// here.
		return 0, ErrGhostChunkRequested
	}
	if tc.IsEmpty() {
		return 0, errEmptyChunk
	}
	if err := tw.checkCount(1); err != nil {
		return 0, err
	}

	c, ok := tc.(CompressedChunk)
	if !ok {
		if arc, ok := tc.(*ArchiveToChunker); ok {
			// Decompress, and recompress since we can only write snappy compressed objects to this store.
			chk, err := arc.ToChunk()
			if err != nil {
				return 0, err
			}
			// Archives can have larger chunks than a table file.
			if err := checkSnappyRecordLength(uint64(len(chk.Data()))); err != nil {
				return 0, err
			}
			c = ChunkToCompressedChunk(chk)
		} else {
			panic(fmt.Sprintf("Unknown chunk type: %T", tc))
		}
	}

	uncmpLen, err := snappy.DecodedLen(c.CompressedData)

	if err != nil {
		return 0, err
	}
	if uncmpLen == 0 {
		// IsEmpty only sees the size of what is compressed.
		return 0, errEmptyChunk
	}

	fullLen, err := tableRecordLength(uint64(len(c.FullCompressedChunk)))
	if err != nil {
		return 0, err
	}
	_, err = tw.sink.Write(c.FullCompressedChunk)

	if err != nil {
		return 0, err
	}

	tw.totalUncompressedData += uint64(uncmpLen)

	// Stored in insertion order
	tw.prefixes = append(tw.prefixes, prefixIndexRec{
		c.H,
		uint32(len(tw.prefixes)),
		fullLen,
	})

	return uint64(fullLen), nil
}

// Finish will write the index and footer of the table file and return the id of the file.
func (tw *CmpChunkTableWriter) Finish() (uint64, string, error) {
	if tw.blockAddr != nil {
		return 0, "", ErrAlreadyFinished
	}

	startSize := tw.sink.Size()
	// This happens to be the chunk data size.
	tw.chunkDataLength = startSize

	blockHash, err := tw.writeIndex()

	if err != nil {
		return 0, "", err
	}

	err = tw.writeFooter()

	if err != nil {
		return 0, "", err
	}

	var h []byte
	h = blockHash.Sum(h)
	blockAddr := hash.New(h[:hash.ByteLen])

	tw.blockAddr = &blockAddr

	endSize := tw.sink.Size()
	return endSize - startSize, tw.blockAddr.String(), nil
}

func (tw *CmpChunkTableWriter) ChunkDataLength() (uint64, error) {
	if tw.chunkDataLength == 0 {
		return 0, errors.New("runtime error: ChunkDataLength invalid before Finish")
	}

	return tw.chunkDataLength, nil
}

// FlushToFile can be called after Finish in order to write the data out to the path provided.
func (tw *CmpChunkTableWriter) FlushToFile(path string) error {
	if tw.blockAddr == nil {
		return ErrNotFinished
	}

	return tw.sink.FlushToFile(path)
}

// Flush can be called after Finish in order to write the data out to the writer provided.
func (tw *CmpChunkTableWriter) Flush(wr io.Writer) error {
	if tw.blockAddr == nil {
		return ErrNotFinished
	}

	err := tw.sink.Flush(wr)

	if err != nil {
		return err
	}

	return nil
}

func (tw *CmpChunkTableWriter) Reader() (io.ReadCloser, error) {
	if tw.blockAddr == nil {
		return nil, ErrNotFinished
	}
	return tw.sink.Reader()
}

// Remove deletes the temp file backing this writer. It is not an error to call
// Remove after the temp file has already been renamed away by FlushToFile, or
// to call it more than once.
func (tw *CmpChunkTableWriter) Remove() error {
	err := os.Remove(tw.path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// Cancel the inprogress write and attempt to cleanup any
// resources associated with it. It is an error to call
// Flush{,ToFile} or Reader after canceling the writer.
//
// The temp file is always removed, even if shutting down the sink fails. The
// sink records the first error its background writer saw and returns it from
// every subsequent call, so bailing out early here would leak the temp file
// forever once any write had failed --- exactly when we can least afford it.
func (tw *CmpChunkTableWriter) Cancel() error {
	return errors.Join(tw.sink.finish(), tw.Remove())
}

func containsDuplicates(prefixes prefixIndexSlice) bool {
	if len(prefixes) == 0 {
		return false
	}
	for i := 0; i < len(prefixes); i++ {
		curr := prefixes[i]
		// The list is sorted by prefixes. We have to perform n^2
		// checks against every run of matching prefixes. For all
		// shapes of real world data this is not a concern.
		for j := i + 1; j < len(prefixes); j++ {
			cmp := prefixes[j]
			if cmp.addr.Prefix() != curr.addr.Prefix() {
				break
			}
			if cmp.addr == curr.addr {
				return true
			}
		}
	}
	return false
}

func (tw *CmpChunkTableWriter) writeIndex() (gohash.Hash, error) {
	if err := tw.checkCount(0); err != nil {
		return nil, err
	}
	sort.Sort(tw.prefixes)

	// We do a sanity check here to assert that we are never writing duplicate chunks into
	// a table file using this interface.
	if containsDuplicates(tw.prefixes) {
		return nil, ErrDuplicateChunkWritten
	}

	pfxScratch := [hash.PrefixLen]byte{}
	blockHash := sha512.New()

	numRecords := uint32(len(tw.prefixes))
	lengthsOffset := lengthsOffset(numRecords)   // skip prefix and ordinal for each record
	suffixesOffset := suffixesOffset(numRecords) // skip size for each record
	indexSz, err := allocSize(indexSize(numRecords), 1)
	if err != nil {
		return nil, err
	}
	buff := make([]byte, indexSz)

	var pos uint64
	for _, pi := range tw.prefixes {
		binary.BigEndian.PutUint64(pfxScratch[:], pi.addr.Prefix())

		// hash prefix
		n := uint64(copy(buff[pos:], pfxScratch[:]))
		if n != hash.PrefixLen {
			return nil, errors.New("failed to copy all data")
		}
		pos += hash.PrefixLen

		// order
		binary.BigEndian.PutUint32(buff[pos:], pi.order)
		pos += ordinalSize

		// length
		offset := lengthsOffset + uint64(pi.order)*lengthSize
		binary.BigEndian.PutUint32(buff[offset:], pi.size)

		// hash suffix
		offset = suffixesOffset + uint64(pi.order)*hash.SuffixLen
		n = uint64(copy(buff[offset:], pi.addr.Suffix()))

		if n != hash.SuffixLen {
			return nil, errors.New("failed to copy all bytes")
		}
	}

	blockHash.Write(buff[suffixesOffset:])
	_, err = tw.sink.Write(buff)

	if err != nil {
		return nil, err
	}

	return blockHash, nil
}

func (tw *CmpChunkTableWriter) writeFooter() error {
	// chunk count
	err := binary.Write(tw.sink, binary.BigEndian, uint32(len(tw.prefixes)))

	if err != nil {
		return err
	}

	// total uncompressed chunk data
	err = binary.Write(tw.sink, binary.BigEndian, tw.totalUncompressedData)

	if err != nil {
		return err
	}

	// magic number
	_, err = tw.sink.Write([]byte(magicNumber))

	if err != nil {
		return err
	}

	return nil
}
