// Copyright 2022 Dolthub, Inc.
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
	"bufio"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime/trace"
	"slices"
	"sync"

	"github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

// journalWriterBuffSize is the size of the statically allocated buffer where journal records are
// built before being written to the journal file on disk. There is not a hard limit on the size
// of records – specifically, some newer data chunking formats (i.e. optimized JSON storage) can
// produce chunks (and therefore chunk records) that are megabytes in size. The current limit of
// 5MB should be large enough to cover all but the most extreme cases.
var journalWriterBuffSize uint32 = 5 * 1024 * 1024

const (
	chunkJournalAddr = chunks.JournalFileID

	journalIndexFileName = "journal.idx"

	// journalIndexDefaultMaxNovel determines how often we flush
	// records qto the out-of-band journal index file.
	journalIndexDefaultMaxNovel = 16384

	// journalMaybeSyncThreshold determines how much un-syncd written data
	// can be outstanding to the journal before we will sync it.
	journalMaybeSyncThreshold = 64 * 1024 * 1024
)

var (
	journalAddr = hash.Parse(chunkJournalAddr)
)

func isJournalAddr(h hash.Hash) bool {
	return h == journalAddr
}

func fileExists(path string) (bool, error) {
	var err error
	if path, err = filepath.Abs(path); err != nil {
		return false, err
	}

	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		// some other I/O error (e.g. EIO, EACCES); surface it rather than
		// dereferencing the nil |info| below
		return false, err
	} else if info.IsDir() {
		return true, fmt.Errorf("expected file %s, found directory", path)
	}
	return true, nil
}

func openJournalWriter(ctx context.Context, path string) (wr *journalWriter, exists bool, err error) {
	var f *os.File
	if path, err = filepath.Abs(path); err != nil {
		return nil, false, err
	}

	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	} else if err != nil {
		return nil, false, err
	} else if info.IsDir() {
		return nil, true, fmt.Errorf("expected file %s found directory", chunkJournalName)
	}
	if f, err = os.OpenFile(path, os.O_RDWR, 0666); err != nil {
		return nil, true, err
	}

	return &journalWriter{
		buf:     nil,
		journal: newJournalFile(f),
		path:    path,
	}, true, nil
}

func createJournalWriter(ctx context.Context, path string) (wr *journalWriter, err error) {
	var f *os.File
	if path, err = filepath.Abs(path); err != nil {
		return nil, err
	}

	_, err = os.Stat(path)
	if err == nil {
		return nil, fmt.Errorf("journal file %s already exists", chunkJournalName)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	if f, err = os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0666); err != nil {
		return nil, err
	}

	return &journalWriter{
		buf:     nil,
		journal: newJournalFile(f),
		path:    path,
	}, nil
}

func deleteJournalAndIndexFiles(ctx context.Context, path string) (err error) {
	if err = os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	idxPath := filepath.Join(filepath.Dir(path), journalIndexFileName)
	// The index doesn't necessarily exist, even if the journal did.
	if err = os.Remove(idxPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

type uncommittedJournalChunk struct {
	addr   hash.Hash
	rng    Range
	uncmp  uint64
	endOff int64
}

type uncommittedBatchMark struct {
	orderLen int
	endOff   int64
}

type journalWriter struct {
	// ranges holds ONLY committed chunk records (at offsets < committedOff).
	ranges      rangeIndex
	journal     *journalFile
	indexWriter *bufio.Writer
	index       *os.File
	path        string
	buf         []byte
	indexed     int64
	unsyncd     uint64
	// uncmpSz is how many bytes the committed chunks have uncompressed, leaving
	// out those before |unsizedEnd|.
	uncmpSz uint64
	// unsizedEnd is the end of the part of the journal whose chunks came from the
	// journal index, which does not have their uncompressed lengths. It is 0 once
	// uncompressedSize has read those from the journal.
	unsizedEnd int64
	// sizeMu is held while uncompressedSize reads them, and acquired before |lock|.
	sizeMu sync.Mutex
	// off indicates the last position that has been written to the journal file.
	off              int64
	committedOff     int64
	uncommittedOrder []uncommittedJournalChunk
	// dirtyTail is set when a failed flush/sync or failed tail truncation left
	// uncommitted or unsynced bytes past committedOff / uncommittedEndOff.
	// Committed ranges stay intact while further writes/commits are blocked
	// until truncation succeeds.
	dirtyTail        bool
	discardCount     uint64
	maxNovel         int
	lock             sync.RWMutex
	batchCrc         uint32
	currentRoot      hash.Hash
	hasCommittedRoot bool
	// closeMu serializes Close calls while closing+readers drain active
	// unlocked/batched getManyCompressed reads without holding lock.
	closeMu                      sync.Mutex
	closing                      bool
	truncatedEmpty               bool
	readers                      sync.WaitGroup
	_testOnBatchRevalidationMiss func(hash.Hash)
}

var errJournalWriterClosed = errors.New("journal writer is closed")

var _ io.Closer = &journalWriter{}

// bootstrapJournal reads in records from the journal file and the journal index file, initializing
// the state of the journalWriter. Root hashes read from root update records in the journal are written
// to |reflogRingBuffer|, which maintains the most recently updated roots which are used to generate the
// reflog. This function returns the most recent root hash for the journal as well as any error encountered.
// The journal index will be truncated to the last valid batch of lookups. Lookups with offsets
// larger than the position of the last valid lookup metadata are rewritten to the index as they
// are added to the novel ranges map. If the number of novel lookups exceeds |wr.maxNovel|, we
// extend the journal index with one metadata flush before existing this function to save indexing
// progress.
func (wr *journalWriter) bootstrapJournal(ctx context.Context, canWrite bool, reflogRingBuffer *reflogRingBuffer, warningsCb func(error)) (last hash.Hash, err error) {
	last, _, err = wr.bootstrapJournalWithPresence(ctx, canWrite, reflogRingBuffer, warningsCb)
	return last, err
}

func (wr *journalWriter) bootstrapJournalWithPresence(ctx context.Context, canWrite bool, reflogRingBuffer *reflogRingBuffer, warningsCb func(error)) (last hash.Hash, hasRoot bool, err error) {
	wr.lock.Lock()
	defer wr.lock.Unlock()

	if wr.maxNovel == 0 {
		wr.maxNovel = journalIndexDefaultMaxNovel
	}
	wr.ranges = newRangeIndex()

	// Load the out-of-band journal index, which lets us skip replaying the
	// already-indexed prefix of the journal. The index is a rebuildable
	// optimization, so index I/O errors and corruption are non-fatal and fall back
	// to a full journal replay; see loadJournalIndex for the lone fatal case
	// (obtaining a writable index handle in read-write mode).
	if err = wr.loadJournalIndex(ctx, canWrite, warningsCb); err != nil {
		return hash.Hash{}, false, err
	}

	wr.unsizedEnd = wr.indexed

	var lastOffset int64
	lastCommittedEnd := wr.indexed
	var pending []uncommittedJournalChunk

	// process the non-indexed portion of the journal starting at |wr.indexed|.
	// Buffer chunk records until a subsequent root hash record commits them,
	// so uncommitted spill tails after the last root record are never indexed
	// or resurrected after a crash/reopen.
	rawOff, err := processJournalRecords(ctx, wr.path, wr.journal.f, canWrite, wr.indexed, func(o int64, r journalRec) error {
		switch r.kind {
		case chunkJournalRecKind:
			rng := Range{
				Offset: uint64(o) + uint64(r.payloadOffset()),
				Length: uint32(len(r.payload)),
			}
			pending = append(pending, uncommittedJournalChunk{
				addr:  r.address,
				rng:   rng,
				uncmp: r.uncompressedPayloadSize(),
			})

		case rootHashJournalRecKind:
			for _, rec := range pending {
				wr.putCommitted(rec)
				if canWrite {
					a := toAddr16(rec.addr)
					if err := writeIndexLookup(wr.indexWriter, lookup{a: a, r: rec.rng}); err != nil {
						return err
					}
					wr.batchCrc = crc32.Update(wr.batchCrc, crcTable, a[:])
				}
			}
			pending = pending[:0]
			lastOffset = o
			lastCommittedEnd = o + int64(r.length)
			last = r.address
			hasRoot = true
			if !reflogDisabled && reflogRingBuffer != nil {
				reflogRingBuffer.Push(reflogRootHashEntry{
					root:      r.address.String(),
					timestamp: r.timestamp,
				})
			}

		default:
			return fmt.Errorf("unknown journal record kind (%d)", r.kind)
		}
		return nil
	}, warningsCb)
	if err != nil {
		return hash.Hash{}, false, err
	}

	if len(pending) > 0 {
		// Trailing chunk records appeared after the last root hash record
		// (an uncommitted spill). Exclude them from wr.ranges and truncate
		// the on-disk file back to the last committed boundary when writable.
		wr.committedOff = lastCommittedEnd
		wr.off = lastCommittedEnd
		if canWrite && rawOff > wr.off {
			if err := wr.journal.f.Truncate(wr.off); err != nil {
				return hash.Hash{}, false, err
			}
			wr.journal.preparedThrough = 0
			if err := wr.journal.f.Sync(); err != nil {
				return hash.Hash{}, false, err
			}
		}
	} else {
		wr.committedOff = rawOff
		wr.off = rawOff
	}

	if canWrite && wr.ranges.novelCount() > wr.maxNovel {
		// save bootstrap progress (never write the index in read-only mode)
		if err := wr.flushIndexRecord(ctx, last, lastOffset); err != nil {
			return hash.Hash{}, false, err
		}
	}

	wr.currentRoot = last
	wr.hasCommittedRoot = hasRoot
	clear(wr.ranges.uncommitted)
	wr.uncommittedOrder = nil
	wr.dirtyTail = false

	return
}

// loadJournalIndex prepares |wr.index|/|wr.indexWriter| and, when an index file
// already exists, reads it to pre-populate |wr.ranges| and |wr.indexed| so the
// subsequent journal replay can skip the indexed prefix.
//
// The journal index is a rebuildable optimization derived entirely from the
// journal; the database's correctness and ability to open depend only on the
// journal. Index I/O errors are therefore classified into exactly one fatal case
// and an otherwise-recoverable rest:
//
//   - Obtaining a writable index handle (read-write mode only) is the lone fatal
//     case. Continued operation requires persisting new index records, so if we
//     cannot open or create the index for writing we fail rather than run in a
//     state where we silently cannot maintain the index.
//   - Everything else about an existing index — checking for it, opening it
//     read-only, statting it, and reading or parsing its contents (transient I/O
//     faults and on-disk corruption alike) — is non-fatal. We surface the problem
//     via |warningsCb| and bootstrap from the journal as if the index were absent.
//
// In read-only mode (we do not hold the lock) we additionally never mutate
// on-disk state: the index is opened read-only and |wr.indexWriter| is left nil,
// which is the signal throughout this type that index writes are disabled.
func (wr *journalWriter) loadJournalIndex(ctx context.Context, canWrite bool, warningsCb func(error)) error {
	p := filepath.Join(filepath.Dir(wr.path), journalIndexFileName)

	exists, err := fileExists(p)
	if err != nil {
		if canWrite {
			return err
		}
		if warningsCb != nil {
			warningsCb(fmt.Errorf("error checking for chunk journal index %s, bootstrapping from journal: %w", p, err))
		}
		return nil
	}

	if canWrite {
		flag := os.O_RDWR
		if !exists {
			flag |= os.O_CREATE
		}
		if wr.index, err = os.OpenFile(p, flag, 0666); err != nil {
			return err
		}
		wr.indexWriter = bufio.NewWriterSize(wr.index, journalIndexDefaultMaxNovel)
	} else {
		if !exists {
			return nil
		}
		if wr.index, err = os.OpenFile(p, os.O_RDONLY, 0666); err != nil {
			if warningsCb != nil {
				warningsCb(fmt.Errorf("error opening chunk journal index %s read-only, bootstrapping from journal: %w", p, err))
			}
			wr.index = nil
			return nil
		}
	}

	if !exists {
		// freshly created read-write index; there is nothing to read yet
		return nil
	}

	// Read and apply the existing index. Any failure here — a transient I/O fault
	// or on-disk corruption — is recoverable: discard the index and rebuild from
	// the journal.
	if rerr := wr.readJournalIndex(ctx, canWrite); rerr != nil {
		if warningsCb != nil {
			warningsCb(fmt.Errorf("error reading chunk journal index %s, rebuilding from journal: %w", p, rerr))
		}
		if cerr := wr.corruptIndexRecovery(canWrite); cerr != nil {
			return fmt.Errorf("error recovering corrupted chunk journal index: %w", cerr)
		}
	}
	return nil
}

// readJournalIndex reads the existing index file referenced by |wr.index|,
// validating each batch and populating |wr.ranges| and |wr.indexed|. On success,
// and only when |canWrite|, the index is rewound to discard any partial trailing
// batch. It returns an error if the index cannot be read or fails validation; the
// caller is responsible for recovery.
func (wr *journalWriter) readJournalIndex(ctx context.Context, canWrite bool) error {
	info, err := wr.index.Stat()
	if err != nil {
		return err
	}

	// initialize range index with enough capacity to
	// avoid rehashing during bootstrapping
	cnt := estimateRangeCount(info)
	wr.ranges.cached = make(map[addr16]Range, cnt)

	eg, ectx := errgroup.WithContext(ctx)
	ch := make(chan []lookup, 4)

	// process the indexed portion of the journal
	var safeIndexOffset int64
	var prev int64
	// the size of the root hash record at |prev|, which the next batch starts with
	var prevRootSz uint32

	eg.Go(func() error {
		defer close(ch)
		var perr error
		safeIndexOffset, perr = processIndexRecords(bufio.NewReader(wr.index), info.Size(), func(m lookupMeta, batch []lookup, batchChecksum uint32) error {
			if m.checkSum != batchChecksum {
				return fmt.Errorf("invalid index checksum (%d != %d)", batchChecksum, m.checkSum)
			}

			if m.batchStart != prev {
				return fmt.Errorf("index records do not cover contiguous region (%d != %d)", m.batchStart, prev)
			}
			prev = m.batchEnd
			if err := m.checkLookups(batch, prevRootSz); err != nil {
				return err
			}

			// |r.end| is expected to point to a root hash record in |wr.journal|
			// containing a hash equal to |r.lastRoot|, validate this here
			h, rootSz, err := peekRootHashAt(wr.journal.f, int64(m.batchEnd))
			if err != nil {
				return err
			} else if h != m.latestHash {
				return fmt.Errorf("invalid index record hash (%s != %s)", h.String(), m.latestHash.String())
			}
			prevRootSz = rootSz

			select {
			case <-ectx.Done():
				return ectx.Err()
			case ch <- batch:
				// record a high-water-mark for the indexed portion of the journal
				wr.indexed = int64(m.batchEnd)
			}
			return nil
		})
		return perr
	})
	// populate range hashmap
	eg.Go(func() error {
		for {
			select {
			case <-ectx.Done():
				return nil
			case ll, ok := <-ch:
				if !ok {
					return nil
				}
				for _, l := range ll {
					wr.ranges.putCached(l.a, l.r)
				}
			}
		}
	})

	if err := eg.Wait(); err != nil {
		return err
	}

	// rewind index to last safe point. Note that |safeIndexOffset| refers to a
	// location in the index file, while |wr.indexed| refers to a position in the
	// journal file. Only mutate the on-disk index when we hold the lock; in
	// read-only mode we keep the in-memory state and leave the file untouched.
	if canWrite {
		if err := wr.truncateIndex(safeIndexOffset); err != nil {
			return err
		}
	}
	wr.ranges = wr.ranges.flatten(ctx)
	return nil
}

// corruptIndexRecovery handles a corrupted or malformed journal index by resetting
// the bootstrapping state so that the journal is replayed from offset 0 without an
// index. When |canWrite| is true, the on-disk index is also truncated so the stale
// data is discarded; in read-only mode we leave the file untouched and only reset
// the in-memory state.
// todo: make backup file?
func (wr *journalWriter) corruptIndexRecovery(canWrite bool) error {
	if canWrite {
		if err := wr.truncateIndex(0); err != nil {
			return err
		}
	}
	// reset bootstrapping state
	wr.off, wr.indexed, wr.uncmpSz = 0, 0, 0
	wr.ranges = newRangeIndex()
	return nil
}

func (wr *journalWriter) truncateIndex(off int64) error {
	if _, err := wr.index.Seek(off, io.SeekStart); err != nil {
		return err
	}
	if err := wr.index.Truncate(off); err != nil {
		return err
	}
	return nil
}

// hasCommittedAddr returns true iff |h| is in the committed prefix of the journal.
func (wr *journalWriter) hasCommittedAddr(h hash.Hash) (ok bool) {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	_, ok = wr.ranges.getCommitted(h)
	return
}

// hasAddr returns true if the journal contains a chunk with addr |h| (committed or uncommitted).
func (wr *journalWriter) hasAddr(h hash.Hash) (ok bool) {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	_, ok = wr.ranges.get(h)
	return
}

// getCompressedChunk reads the CompressedChunks with addr |h|.
func (wr *journalWriter) getCompressedChunk(h hash.Hash) (CompressedChunk, error) {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	if wr.journal == nil || wr.closing {
		return CompressedChunk{}, errJournalWriterClosed
	}
	r, ok := wr.ranges.get(h)
	if !ok {
		return CompressedChunk{}, nil
	}
	buf := make([]byte, r.Length)
	if _, err := wr.readAt(buf, int64(r.Offset)); err != nil {
		return CompressedChunk{}, err
	}
	return NewCompressedChunk(hash.Hash(h), buf)
}

// getCompressedChunkAtRange reads the CompressedChunk with addr |h| at |r|.
func (wr *journalWriter) getCompressedChunkAtRange(r Range, h hash.Hash) (CompressedChunk, error) {
	buf := make([]byte, r.Length)
	if _, err := wr.readAt(buf, int64(r.Offset)); err != nil {
		return CompressedChunk{}, err
	}
	return NewCompressedChunk(hash.Hash(h), buf)
}

// readCompressedChunkAt reads the chunk at |r| directly from |f|. |r| must lie
// within the immutable flushed committed prefix [0, min(wr.off, wr.committedOff)),
// and the caller must hold a |readers| pin so that |f| stays open.
func readCompressedChunkAt(f *os.File, r Range, h hash.Hash) (CompressedChunk, error) {
	buf := make([]byte, r.Length)
	if _, err := f.ReadAt(buf, int64(r.Offset)); err != nil {
		return CompressedChunk{}, err
	}
	return NewCompressedChunk(h, buf)
}

// getRange returns a Range for the committed chunk with addr |h|, flushing only
// the committed prefix [wr.off, wr.committedOff) if needed so remote downloads
// never advertise offsets into the retractable uncommitted tail.
func (wr *journalWriter) getRange(ctx context.Context, behavior dherrors.FatalBehavior, h hash.Hash) (rng Range, ok bool, err error) {
	wr.lock.RLock()
	if wr.journal == nil || wr.closing {
		wr.lock.RUnlock()
		return Range{}, false, errJournalWriterClosed
	}
	rng, ok = wr.ranges.getCommitted(h)
	needsFlush := ok && int64(rng.Offset)+int64(rng.Length) > wr.off
	wr.lock.RUnlock()
	if !ok || !needsFlush {
		return rng, ok, nil
	}

	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return Range{}, false, errJournalWriterClosed
	}
	rng, ok = wr.ranges.getCommitted(h)
	if !ok {
		return Range{}, false, nil
	}
	if wr.off < wr.committedOff {
		commitLen := wr.committedOff - wr.off
		if _, err = wr.journal.writeAt(wr.buf[:commitLen], wr.off); err != nil {
			return Range{}, false, dherrors.Fatalf(behavior, "%w: error writing to database journal file", err)
		}
		copy(wr.buf, wr.buf[commitLen:])
		wr.buf = wr.buf[:len(wr.buf)-int(commitLen)]
		wr.off = wr.committedOff
	}
	return rng, true, nil
}

// writeCompressedChunk writes |cc| to the journal as an uncommitted spill
// record until commitRootHash commits it.
func (wr *journalWriter) writeCompressedChunk(ctx context.Context, behavior dherrors.FatalBehavior, cc CompressedChunk) error {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return errJournalWriterClosed
	}
	if wr.dirtyTail {
		return errors.New("chunk journal has pending uncommitted tail truncation")
	}
	recordLen, payloadOff := chunkRecordSize(cc)
	rng := Range{
		Offset: uint64(wr.offset()) + uint64(payloadOff),
		Length: uint32(len(cc.FullCompressedChunk)),
	}
	buf, err := wr.getBytes(ctx, behavior, int(recordLen))
	if err != nil {
		wr.dirtyTail = true
		return err
	}
	wr.unsyncd += uint64(recordLen)
	_ = writeChunkRecord(buf, cc)
	if wr.ranges.uncommitted == nil {
		wr.ranges.uncommitted = make(map[hash.Hash]Range)
	}
	wr.ranges.uncommitted[cc.H] = rng
	wr.uncommittedOrder = append(wr.uncommittedOrder, uncommittedJournalChunk{
		addr:   cc.H,
		rng:    rng,
		uncmp:  snappyUncompressedLen(cc.CompressedData),
		endOff: wr.offset(),
	})

	// Flush dirty pages to bound page-cache accumulation during large spills,
	// without writing a root hash record (which would falsely commit spilled
	// chunks on crash/reopen).
	if wr.unsyncd > journalMaybeSyncThreshold {
		if err := wr.flush(ctx, behavior); err != nil {
			wr.dirtyTail = true
			return err
		}
		if err := wr.journal.syncData(); err != nil {
			wr.dirtyTail = true
			return dherrors.Fatalf(behavior, "%w: error syncing journal", err)
		}
		wr.unsyncd = 0
	}

	return nil
}

// commitRootHash commits |root| to the journal and syncs the file to disk.
func (wr *journalWriter) commitRootHash(ctx context.Context, behavior dherrors.FatalBehavior, root hash.Hash) error {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	return wr.commitRootHashUnlocked(ctx, behavior, root)
}

// flushAndSync flushes any buffered chunk records and syncs the journal data
// to disk without writing a root record, ensuring chunk bytes are durable
// before a backing manifest update publishes a dependency on them.
func (wr *journalWriter) flushAndSync(ctx context.Context, behavior dherrors.FatalBehavior) error {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return errJournalWriterClosed
	}
	if wr.dirtyTail {
		return errors.New("chunk journal has pending uncommitted tail truncation")
	}
	if len(wr.buf) == 0 && wr.unsyncd == 0 {
		return nil
	}
	if len(wr.buf) > 0 {
		if err := wr.flush(ctx, behavior); err != nil {
			wr.dirtyTail = true
			return err
		}
	}
	if err := wr.journal.syncData(); err != nil {
		wr.dirtyTail = true
		return dherrors.Fatalf(behavior, "%w: error syncing journal", err)
	}
	wr.unsyncd = 0
	return nil
}

func (wr *journalWriter) size() int64 {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	return wr.off
}

func (wr *journalWriter) hasUnsyncedData() bool {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return len(wr.buf) > 0 || wr.unsyncd > 0
}

func (wr *journalWriter) lastRoot() hash.Hash {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return wr.currentRoot
}

func (wr *journalWriter) committedOffset() int64 {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return wr.committedOff
}

func (wr *journalWriter) hasUncommitted() bool {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return len(wr.ranges.uncommitted) > 0 || wr.dirtyTail || wr.offset() > wr.committedOff
}

func (wr *journalWriter) hasDirtyTail() bool {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return wr.dirtyTail || wr.offset() > wr.uncommittedEndOff()
}

func (wr *journalWriter) lastCommittedRoot() (hash.Hash, bool) {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return wr.currentRoot, wr.hasCommittedRoot
}

func (wr *journalWriter) getDiscardCount() uint64 {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return wr.discardCount
}

func (wr *journalWriter) isOpen() bool {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return wr.journal != nil && !wr.closing
}

func (wr *journalWriter) uncommittedEndOff() int64 {
	if len(wr.uncommittedOrder) == 0 {
		return wr.committedOff
	}
	return wr.uncommittedOrder[len(wr.uncommittedOrder)-1].endOff
}

func (wr *journalWriter) markUncommittedBatch() uncommittedBatchMark {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return uncommittedBatchMark{
		orderLen: len(wr.uncommittedOrder),
		endOff:   wr.uncommittedEndOff(),
	}
}

// rollbackUncommittedBatch reverts all uncommitted chunk records appended after
// |mark| (preserving any earlier successful uncommitted batches) so a failed
// memtable Persist cannot leave a partial batch eligible for commit.
func (wr *journalWriter) rollbackUncommittedBatch(mark uncommittedBatchMark) {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return
	}
	if len(wr.uncommittedOrder) > mark.orderLen {
		earlier := make(map[hash.Hash]Range, mark.orderLen)
		for _, rec := range wr.uncommittedOrder[:mark.orderLen] {
			earlier[rec.addr] = rec.rng
		}
		for _, rec := range wr.uncommittedOrder[mark.orderLen:] {
			if prevRng, ok := earlier[rec.addr]; ok {
				wr.ranges.uncommitted[rec.addr] = prevRng
			} else {
				delete(wr.ranges.uncommitted, rec.addr)
			}
		}
		wr.uncommittedOrder = wr.uncommittedOrder[:mark.orderLen]
	}
	target := wr.uncommittedEndOff()
	if wr.off <= target && !wr.dirtyTail {
		wr.buf = wr.buf[:target-wr.off]
		return
	}
	var truncateTo int64
	if wr.off <= target {
		wr.buf = wr.buf[:target-wr.off]
		truncateTo = wr.off
	} else {
		wr.buf = wr.buf[:0]
		truncateTo = target
	}
	wr.dirtyTail = true
	if err := wr.journal.f.Truncate(truncateTo); err != nil {
		return
	}
	wr.journal.preparedThrough = 0
	if err := wr.journal.f.Sync(); err != nil {
		return
	}
	wr.off = truncateTo
	if len(wr.uncommittedOrder) == 0 {
		wr.unsyncd = 0
	}
	wr.dirtyTail = false
}

// clearFailedRootTail truncates any failed or unsynced tail bytes past the end
// of committed and valid uncommitted chunk records (truncating all the way to
// committedOff when no uncommitted chunks exist).
func (wr *journalWriter) clearFailedRootTail() error {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return errJournalWriterClosed
	}
	if !wr.dirtyTail && wr.offset() <= wr.uncommittedEndOff() {
		return nil
	}
	target := wr.uncommittedEndOff()
	var truncateTo int64
	if wr.off <= target {
		wr.buf = wr.buf[:target-wr.off]
		truncateTo = wr.off
	} else {
		wr.buf = wr.buf[:0]
		truncateTo = target
	}
	wr.dirtyTail = true
	if err := wr.journal.f.Truncate(truncateTo); err != nil {
		return err
	}
	wr.journal.preparedThrough = 0
	if err := wr.journal.f.Sync(); err != nil {
		return err
	}
	wr.off = truncateTo
	if len(wr.uncommittedOrder) == 0 {
		wr.unsyncd = 0
	}
	wr.dirtyTail = false
	return nil
}

// discardUncommitted discards uncommitted spilled chunk records past
// |wr.committedOff| without mutating or rebuilding |wr.ranges.novel|,
// |wr.ranges.cached|, or |wr.index| (which hold only committed records in
// [0, wr.committedOff)). Clearing |wr.ranges.uncommitted| BEFORE shortening
// |wr.buf| or truncating |wr.journal.f| guarantees that concurrent or
// subsequent reads remain safe even if Truncate or Sync fails.
func (wr *journalWriter) discardUncommitted() error {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return errJournalWriterClosed
	}
	if len(wr.ranges.uncommitted) == 0 && !wr.dirtyTail && wr.offset() <= wr.committedOff {
		return nil
	}
	wr.discardCount++
	clear(wr.ranges.uncommitted)
	wr.uncommittedOrder = nil
	target := wr.committedOff
	if wr.off <= target && !wr.dirtyTail {
		wr.buf = wr.buf[:target-wr.off]
		wr.unsyncd = 0
		return nil
	}
	var truncateTo int64
	if wr.off <= target {
		wr.buf = wr.buf[:target-wr.off]
		truncateTo = wr.off
	} else {
		wr.buf = wr.buf[:0]
		truncateTo = target
	}
	// Uncommitted or unsynced bytes may have been flushed past target; truncate
	// the file cleanly while leaving committed ranges [0, committedOff) intact.
	wr.dirtyTail = true
	if err := wr.journal.f.Truncate(truncateTo); err != nil {
		return err
	}
	wr.journal.preparedThrough = 0
	if err := wr.journal.f.Sync(); err != nil {
		return err
	}
	wr.off = truncateTo
	wr.unsyncd = 0
	wr.dirtyTail = false
	return nil
}

func (wr *journalWriter) commitRootHashUnlocked(ctx context.Context, behavior dherrors.FatalBehavior, root hash.Hash) error {
	defer trace.StartRegion(ctx, "commit-root").End()
	if wr.journal == nil || wr.closing {
		return errJournalWriterClosed
	}
	if wr.dirtyTail {
		return errors.New("chunk journal has pending uncommitted tail truncation")
	}

	prevBufLen := len(wr.buf)
	prevOff := wr.off
	buf, err := wr.getBytes(ctx, behavior, rootHashRecordSize())
	if err != nil {
		wr.dirtyTail = true
		return err
	}
	n := writeRootHashRecord(buf, root)
	wr.unsyncd += uint64(n)
	if err = wr.flush(ctx, behavior); err != nil {
		if wr.off == prevOff && len(wr.buf) >= prevBufLen {
			wr.buf = wr.buf[:prevBufLen]
		}
		wr.dirtyTail = true
		return err
	}
	func() {
		defer trace.StartRegion(ctx, "sync").End()

		err = wr.journal.syncData()
	}()
	if err != nil {
		wr.dirtyTail = true
		return dherrors.Fatalf(behavior, "%w: error syncing journal", err)
	}

	// Promote all uncommitted spilled chunks, advance currentRoot, AND advance
	// committedOff together AFTER syncData succeeds and BEFORE auxiliary index
	// I/O so neither a sync failure nor an index failure can desync currentRoot,
	// wr.ranges, and committedOff.
	wr.currentRoot = root
	wr.hasCommittedRoot = true
	committedBatch := wr.uncommittedOrder
	for _, rec := range committedBatch {
		wr.putCommitted(rec)
	}
	clear(wr.ranges.uncommitted)
	wr.uncommittedOrder = nil
	wr.unsyncd = 0
	wr.committedOff = wr.offset()

	if wr.indexWriter != nil {
		for _, rec := range committedBatch {
			a := toAddr16(rec.addr)
			if ierr := writeIndexLookup(wr.indexWriter, lookup{a: a, r: rec.rng}); ierr != nil {
				return ierr
			}
			wr.batchCrc = crc32.Update(wr.batchCrc, crcTable, a[:])
		}
	}
	if wr.ranges.novelCount() > wr.maxNovel {
		o := wr.offset() - int64(n) // pre-commit journal offset
		if err := wr.flushIndexRecord(ctx, root, o); err != nil {
			return err
		}
	}
	return nil
}

// flushIndexRecord writes metadata for a range of index lookups to the
// out-of-band journal index file. Index records accelerate journal
// bootstrapping by reducing the amount of the journal that must be processed.
func (wr *journalWriter) flushIndexRecord(ctx context.Context, root hash.Hash, end int64) (err error) {
	defer trace.StartRegion(ctx, "flushIndexRecord").End()
	if err := writeJournalIndexMeta(wr.indexWriter, root, wr.indexed, end, wr.batchCrc); err != nil {
		return err
	}
	wr.batchCrc = 0
	wr.ranges = wr.ranges.flatten(ctx)
	// set a new high-water-mark for the indexed portion of the journal
	wr.indexed = end
	return
}

// readAt reads len(p) bytes from the journal at offset |off|.
func (wr *journalWriter) readAt(p []byte, off int64) (n int, err error) {
	if wr.journal == nil {
		return 0, errJournalWriterClosed
	}
	if off < 0 {
		return 0, fmt.Errorf("journal read at negative offset %d", off)
	}
	var bp []byte
	if off < wr.off {
		// fill some or all of |p| from |wr.file|
		// The distance to the end of the file does not have to fit in an int, but
		// it does if it is less than len(p).
		if remaining := wr.off - off; remaining < int64(len(p)) {
			// straddled read
			fread := int(remaining)
			bp = p[fread:]
			p = p[:fread]
		}
		if n, err = wr.journal.f.ReadAt(p, off); err != nil {
			return 0, err
		}
		off = 0
	} else {
		// fill all of |p| from |wr.buf|
		bp = p
		off -= wr.off
	}
	if off > int64(len(wr.buf)-len(bp)) {
		return n, fmt.Errorf("journal read of %d bytes is past the end of the journal", len(bp))
	}
	n += copy(bp, wr.buf[off:])
	return
}

// journalWriterMinBuffSize is the initial capacity of the chunk journal write
// buffer (64 KB). It is sized to batch multiple compressed chunks per write
// syscall while keeping the memory footprint per open journal small.
const journalWriterMinBuffSize = 64 * 1024

// getBytes reserves a contiguous slice of |n| bytes in buf for the caller to
// populate. The returned slice is only valid until the next call to getBytes or
// flush.
//
// When the buffer has not yet been allocated or cannot fit |n| bytes, getBytes
// allocates or grows the buffer up to journalWriterBuffSize, sizing to at least
// journalWriterMinBuffSize to avoid allocation churn on chunk writes.
//
// Because chunk records must be formatted as single contiguous slices,
// individual records cannot exceed journalWriterBuffSize. If |n| exceeds this
// ceiling, getBytes returns an error to prevent unbounded buffer growth.
func (wr *journalWriter) getBytes(ctx context.Context, behavior dherrors.FatalBehavior, n int) (buf []byte, err error) {
	if n > int(journalWriterBuffSize) {
		err = fmt.Errorf("requested bytes (%d) exceeds capacity (%d)", n, journalWriterBuffSize)
		return
	} else if n > cap(wr.buf)-len(wr.buf) {
		if err = wr.flush(ctx, behavior); err != nil {
			return
		}
	}
	if n > cap(wr.buf) {
		wr.buf = make([]byte, 0, max(min(journalWriterMinBuffSize, int(journalWriterBuffSize)), n))
	}
	l := len(wr.buf)
	wr.buf = wr.buf[:l+n]
	buf = wr.buf[l : l+n]
	return
}

// flush writes buffered chunk data in buf to the journal file at off.
//
// If buf is empty, flush does nothing.
//
// After writing, off advances by the written bytes. Buffers larger than
// journalWriterMinBuffSize are reset to nil to reclaim memory, while standard
// buffers are retained to avoid allocation overhead on chunk writes.
//
// Any write error encountered is reported according to |behavior|.
func (wr *journalWriter) flush(ctx context.Context, behavior dherrors.FatalBehavior) (err error) {
	defer trace.StartRegion(ctx, "flush journal").End()
	if wr.journal == nil {
		return errJournalWriterClosed
	}
	if len(wr.buf) == 0 {
		return nil
	}
	if _, err = wr.journal.writeAt(wr.buf, wr.off); err != nil {
		return dherrors.Fatalf(behavior, "%w: error writing to database journal file", err)
	}
	wr.off += int64(len(wr.buf))
	if cap(wr.buf) > journalWriterMinBuffSize {
		wr.buf = nil
	} else {
		wr.buf = wr.buf[:0]
	}
	return
}

// maybeFlush flushes buffered data, if any exists.
func (wr *journalWriter) maybeFlush(ctx context.Context, behavior dherrors.FatalBehavior) (err error) {
	wr.lock.RLock()
	if wr.journal == nil || wr.closing {
		wr.lock.RUnlock()
		return errJournalWriterClosed
	}
	empty := len(wr.buf) == 0
	wr.lock.RUnlock()
	if empty {
		return
	}
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return errJournalWriterClosed
	}
	return wr.flush(ctx, behavior)
}

type journalWriterSnapshot struct {
	io.Reader
	closer func() error
}

func (s journalWriterSnapshot) Close() error {
	return s.closer()
}

// snapshot returns an io.Reader with a consistent view of the current state of
// the journal file (including buffered records). Used by unit tests; production
// table-file readers use committedSnapshot so clones never export uncommitted spills.
func (wr *journalWriter) snapshot(ctx context.Context, behavior dherrors.FatalBehavior) (io.ReadCloser, int64, error) {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return nil, 0, errJournalWriterClosed
	}
	if err := wr.flush(ctx, behavior); err != nil {
		return nil, 0, err
	}
	// open a new file descriptor with an
	// independent lifecycle from |wr.file|
	f, err := os.Open(wr.path)
	if err != nil {
		return nil, 0, err
	}
	return journalWriterSnapshot{
		io.LimitReader(f, wr.off),
		func() error {
			return f.Close()
		},
	}, wr.off, nil
}

func (wr *journalWriter) captureCommittedSnapshotPoint() (int64, os.FileInfo, error) {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	if wr.journal == nil || wr.closing {
		return 0, nil, errJournalWriterClosed
	}
	info, err := wr.journal.f.Stat()
	if err != nil {
		return 0, nil, err
	}
	return wr.committedOff, info, nil
}

// committedSnapshot returns an io.Reader covering ONLY the committed prefix
// [0, wr.committedOff) of the live journal file so clones and iterators never
// export uncommitted spills or read a retired/replaced journal file.
func (wr *journalWriter) committedSnapshot(ctx context.Context, behavior dherrors.FatalBehavior) (io.ReadCloser, int64, error) {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return nil, 0, errJournalWriterClosed
	}
	liveInfo, err := wr.journal.f.Stat()
	if err != nil {
		return nil, 0, err
	}
	return wr.committedSnapshotAtLocked(behavior, wr.committedOff, liveInfo)
}

// committedSnapshotAt opens an independent snapshot bounded to the exact
// committed boundary |limitOff| and file identity |expectedInfo| captured at
// Sources() time. It fails if the writer was closed or replaced by GC.
func (wr *journalWriter) committedSnapshotAt(ctx context.Context, behavior dherrors.FatalBehavior, limitOff int64, expectedInfo os.FileInfo) (io.ReadCloser, int64, error) {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return nil, 0, errJournalWriterClosed
	}
	return wr.committedSnapshotAtLocked(behavior, limitOff, expectedInfo)
}

func (wr *journalWriter) committedSnapshotAtLocked(behavior dherrors.FatalBehavior, limitOff int64, expectedInfo os.FileInfo) (io.ReadCloser, int64, error) {
	f, err := wr.openCommittedLocked(behavior, limitOff, expectedInfo)
	if err != nil {
		return nil, 0, err
	}
	return journalWriterSnapshot{
		io.LimitReader(f, limitOff),
		func() error {
			return f.Close()
		},
	}, limitOff, nil
}

// committedRangesSnapshot returns the ranges of all committed chunks, and a file
// to read them from which stays valid when the writer is closed or replaced. The
// caller has to close it.
func (wr *journalWriter) committedRangesSnapshot(behavior dherrors.FatalBehavior) (f *os.File, novel map[hash.Hash]Range, cached map[addr16]Range, err error) {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil || wr.closing {
		return nil, nil, nil, errJournalWriterClosed
	}
	liveInfo, err := wr.journal.f.Stat()
	if err != nil {
		return nil, nil, nil, err
	}
	f, err = wr.openCommittedLocked(behavior, wr.committedOff, liveInfo)
	if err != nil {
		return nil, nil, nil, err
	}
	return f, maps.Clone(wr.ranges.novel), maps.Clone(wr.ranges.cached), nil
}

// openCommittedLocked opens the journal file independently of |wr|, once the
// journal is written up to |limitOff|. Callers hold |wr.lock| for writing.
func (wr *journalWriter) openCommittedLocked(behavior dherrors.FatalBehavior, limitOff int64, expectedInfo os.FileInfo) (*os.File, error) {
	if limitOff > wr.committedOff {
		return nil, errors.New("chunk journal committed boundary regressed")
	}
	if wr.off < limitOff {
		commitLen := limitOff - wr.off
		if _, err := wr.journal.writeAt(wr.buf[:commitLen], wr.off); err != nil {
			return nil, dherrors.Fatalf(behavior, "%w: error writing to database journal file", err)
		}
		copy(wr.buf, wr.buf[commitLen:])
		wr.buf = wr.buf[:len(wr.buf)-int(commitLen)]
		wr.off = limitOff
	}
	f, err := os.Open(wr.path)
	if err != nil {
		return nil, err
	}
	fInfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if expectedInfo != nil && !os.SameFile(expectedInfo, fInfo) {
		_ = f.Close()
		return nil, errors.New("chunk journal file replaced since snapshot point")
	}
	if fInfo.Size() < limitOff {
		_ = f.Close()
		return nil, fmt.Errorf("chunk journal shorter than snapshot boundary (%d < %d)", fInfo.Size(), limitOff)
	}
	return f, nil
}

func (wr *journalWriter) offset() int64 {
	return wr.off + int64(len(wr.buf))
}

func (wr *journalWriter) currentSize() int64 {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return wr.offset()
}

// putCommitted adds a chunk which has just been committed to |wr.ranges|. A chunk
// which is in the journal more than once keeps its range, and its uncompressed size
// is counted once. Callers hold |wr.lock| for writing.
func (wr *journalWriter) putCommitted(rec uncommittedJournalChunk) {
	if _, ok := wr.ranges.getCommitted(rec.addr); ok {
		return
	}
	wr.ranges.put(rec.addr, rec.rng)
	wr.uncmpSz += rec.uncmp
}

// uncompressedSize returns how many bytes the committed chunks have uncompressed.
//
// The journal index does not store that. If the journal was opened with one, the
// first call reads the lengths of the chunks in it from the journal, so that opening
// a journal does not have to. No lock which reads or writes need is held meanwhile.
func (wr *journalWriter) uncompressedSize() (uint64, error) {
	wr.sizeMu.Lock()
	defer wr.sizeMu.Unlock()

	size, ok, err := func() (uint64, bool, error) {
		wr.lock.RLock()
		defer wr.lock.RUnlock()
		if wr.unsizedEnd == 0 {
			return wr.uncmpSz, true, nil
		}
		if wr.journal == nil || wr.closing {
			return 0, false, errJournalWriterClosed
		}
		// Close waits for this.
		wr.readers.Add(1)
		return 0, false, nil
	}()
	if ok || err != nil {
		return size, err
	}
	defer wr.readers.Done()

	f, ranges := wr.unsizedRanges()
	unsized, err := sumDecodedLens(f, ranges)
	if err != nil {
		return 0, fmt.Errorf("cannot determine the uncompressed size of the journal: %w", err)
	}

	wr.lock.Lock()
	defer wr.lock.Unlock()
	wr.uncmpSz += unsized
	wr.unsizedEnd = 0
	return wr.uncmpSz, nil
}

// unsizedRanges returns the ranges of the chunks which are not part of |wr.uncmpSz|,
// and the file they are in. Callers hold |wr.sizeMu| and have a |wr.readers| pin.
func (wr *journalWriter) unsizedRanges() (*os.File, []Range) {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	// Chunks written since the journal was opened can be in |cached| as well.
	var ranges []Range
	for _, r := range wr.ranges.cached {
		if r.Offset < uint64(wr.unsizedEnd) {
			ranges = append(ranges, r)
		}
	}
	return wr.journal.f, ranges
}

// sumDecodedLens returns how many bytes the chunk records at |ranges| of |f| have
// uncompressed between them. It sorts |ranges|.
func sumDecodedLens(f io.ReaderAt, ranges []Range) (sum uint64, err error) {
	slices.SortFunc(ranges, func(a, b Range) int {
		return cmp.Compare(a.Offset, b.Offset)
	})
	// Only the start of each record is needed, but many of them fit in one read.
	buf := make([]byte, 64*1024)
	var window []byte
	var windowOff uint64
	for _, r := range ranges {
		if r.Length <= checksumSize || r.Offset > math.MaxInt64 {
			return 0, fmt.Errorf("invalid chunk record of %d bytes at offset %d", r.Length, r.Offset)
		}
		need := min(uint64(r.Length-checksumSize), binary.MaxVarintLen32)
		if r.Offset+need > windowOff+uint64(len(window)) {
			n, err := f.ReadAt(buf, int64(r.Offset))
			if err != nil && !errors.Is(err, io.EOF) {
				return 0, err
			}
			if uint64(n) < need {
				return 0, fmt.Errorf("chunk record at offset %d: %w", r.Offset, io.ErrUnexpectedEOF)
			}
			window, windowOff = buf[:n], r.Offset
		}
		start := r.Offset - windowOff
		sum += snappyUncompressedLen(window[start : start+need])
	}
	return sum, nil
}

// committedCount64 returns the number of committed chunks. There is no limit on
// how many a journal can have, so it does not have to fit in the uint32 which a
// tableSpec has for it.
func (wr *journalWriter) committedCount64() uint64 {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return wr.ranges.committedCount64()
}

// recordCount64 is committedCount64 with the uncommitted chunks included.
func (wr *journalWriter) recordCount64() uint64 {
	wr.lock.RLock()
	defer wr.lock.RUnlock()
	return wr.ranges.count64()
}

func (wr *journalWriter) Close() (err error) {
	wr.closeMu.Lock()
	defer wr.closeMu.Unlock()

	wr.lock.Lock()
	if wr.journal == nil {
		wr.lock.Unlock()
		logrus.Warnf("journal writer has already been closed (%s)", wr.path)
		return nil
	}
	wr.closing = true
	wr.lock.Unlock()

	// Wait for already-admitted getManyCompressed batches and callbacks to
	// finish without holding |lock|, so in-flight batches can finish their
	// short RLock reads cleanly while new reads fail fast with errJournalWriterClosed.
	wr.readers.Wait()

	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.journal == nil {
		return nil
	}

	// Discard any uncommitted or unsynced tail rather than flushing or syncing
	// it to disk on Close, so reopening cannot resurrect expired spills or failed
	// root records.
	var flushErr error
	if len(wr.ranges.uncommitted) > 0 || wr.dirtyTail || wr.offset() > wr.committedOff {
		clear(wr.ranges.uncommitted)
		wr.uncommittedOrder = nil
		target := wr.committedOff
		if wr.off <= target && !wr.dirtyTail {
			wr.buf = wr.buf[:target-wr.off]
		} else {
			truncateTo := target
			if wr.off <= target {
				wr.buf = wr.buf[:target-wr.off]
				truncateTo = wr.off
			} else {
				wr.buf = wr.buf[:0]
			}
			if terr := wr.journal.f.Truncate(truncateTo); terr != nil {
				flushErr = terr
			} else {
				wr.journal.preparedThrough = 0
				if serr := wr.journal.f.Sync(); serr != nil {
					flushErr = serr
				} else {
					wr.off = truncateTo
				}
			}
		}
		wr.unsyncd = 0
		wr.dirtyTail = false
	}

	// Let caller fatal on Close. Always close both descriptors even if flushing
	// buffered bytes fails, while preserving the flush error.
	if len(wr.buf) > 0 {
		if ferr := wr.flush(context.Background(), dherrors.FatalBehaviorError); ferr != nil {
			flushErr = errors.Join(flushErr, ferr)
		}
	}
	if wr.index != nil {
		// indexWriter is nil when the journal was opened read-only
		if wr.indexWriter != nil {
			_ = wr.indexWriter.Flush()
		}
		if cerr := wr.index.Close(); cerr != nil && err == nil {
			err = cerr
		}
		wr.index = nil
		wr.indexWriter = nil
	}
	if flushErr == nil {
		if cerr := wr.journal.finish(wr.off); cerr != nil && err == nil {
			err = cerr
		}
	}
	if cerr := wr.journal.f.Close(); cerr != nil {
		if err == nil {
			err = cerr
		}
	}
	// Go's os.File.Close releases the underlying descriptor even when it
	// returns an error, so always mark the writer closed while preserving err.
	wr.journal = nil

	if flushErr != nil {
		if err != nil {
			return errors.Join(flushErr, err)
		}
		return flushErr
	}
	return err
}

// truncateToEmpty truncates an open journal file (and index if open) to zero
// bytes and syncs the journal file. Callers must only invoke this when the
// journal holds zero committed chunks (e.g. retiring a root-only journal on
// platforms without directory sync) so stale root records cannot roll back
// subsequent table-file commits on reopen. Once truncation succeeds, repeated
// calls are idempotent no-ops even after the writer has been closed so
// retirement retries can complete cleanly after a Close error.
func (wr *journalWriter) truncateToEmpty() error {
	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.truncatedEmpty {
		return nil
	}
	if wr.journal == nil || wr.closing {
		return errJournalWriterClosed
	}
	if wr.ranges.committedCount64() > 0 {
		return errors.New("cannot truncate chunk-bearing journal to empty")
	}
	if err := wr.journal.f.Truncate(0); err != nil {
		return err
	}
	wr.journal.preparedThrough = 0
	if err := wr.journal.f.Sync(); err != nil {
		return err
	}
	if wr.index != nil {
		if wr.indexWriter != nil {
			wr.indexWriter.Reset(wr.index)
		}
		if err := wr.truncateIndex(0); err != nil {
			return err
		}
	}
	wr.buf = wr.buf[:0]
	wr.off = 0
	wr.committedOff = 0
	wr.indexed = 0
	wr.unsyncd = 0
	wr.uncmpSz = 0
	wr.unsizedEnd = 0
	wr.batchCrc = 0
	wr.ranges = newRangeIndex()
	wr.uncommittedOrder = nil
	wr.dirtyTail = false
	wr.currentRoot = hash.Hash{}
	wr.hasCommittedRoot = false
	wr.truncatedEmpty = true
	return nil
}

// closeDescriptorsOnly releases the open index and journal file descriptors
// without flushing, truncating, or modifying on-disk files. Used when aborting
// a failed bootstrap so previously committed data on disk is never truncated.
func (wr *journalWriter) closeDescriptorsOnly() (err error) {
	wr.closeMu.Lock()
	defer wr.closeMu.Unlock()

	wr.lock.Lock()
	if wr.journal == nil {
		wr.lock.Unlock()
		return nil
	}
	wr.closing = true
	wr.lock.Unlock()

	wr.readers.Wait()

	wr.lock.Lock()
	defer wr.lock.Unlock()
	if wr.index != nil {
		if cerr := wr.index.Close(); cerr != nil && err == nil {
			err = cerr
		}
		wr.index = nil
		wr.indexWriter = nil
	}
	if wr.journal != nil {
		if cerr := wr.journal.f.Close(); cerr != nil {
			if err == nil {
				err = cerr
			}
		}
		wr.journal = nil
	}
	return err
}

// A rangeIndex maps chunk addresses to read Ranges in the chunk journal file.
type rangeIndex struct {
	// novel Ranges represent committed chunks written to the journal that have
	// not yet been flushed into an out-of-band journal index record.
	novel map[hash.Hash]Range

	// cached Ranges are committed chunks bootstrapped from an out-of-band
	// journal index file, keyed by a 16-byte prefix of their addr.
	cached map[addr16]Range

	// uncommitted Ranges represent in-flight spilled chunks written past
	// committedOff that have not yet been committed by commitRootHash.
	uncommitted map[hash.Hash]Range
}

type addr16 [16]byte

func toAddr16(full hash.Hash) (prefix addr16) {
	copy(prefix[:], full[:])
	return
}

func newRangeIndex() rangeIndex {
	return rangeIndex{
		novel:       make(map[hash.Hash]Range),
		cached:      make(map[addr16]Range),
		uncommitted: make(map[hash.Hash]Range),
	}
}

func estimateRangeCount(info os.FileInfo) uint32 {
	return uint32(info.Size()/32) + journalIndexDefaultMaxNovel
}

func (idx rangeIndex) getCommitted(h hash.Hash) (rng Range, ok bool) {
	rng, ok = idx.novel[h]
	if !ok {
		rng, ok = idx.cached[toAddr16(h)]
	}
	return
}

func (idx rangeIndex) get(h hash.Hash) (rng Range, ok bool) {
	if rng, ok = idx.getCommitted(h); ok {
		return rng, true
	}
	rng, ok = idx.uncommitted[h]
	return
}

func (idx rangeIndex) put(h hash.Hash, rng Range) {
	idx.novel[h] = rng
}

func (idx rangeIndex) putCached(a addr16, rng Range) {
	idx.cached[a] = rng
}

func (idx rangeIndex) committedCount64() uint64 {
	return sumLens(len(idx.novel), len(idx.cached))
}

func (idx rangeIndex) count64() uint64 {
	return sumLens(len(idx.novel), len(idx.cached), len(idx.uncommitted))
}

// sumLens adds up |lens| without wrapping, whatever the size of an int.
func sumLens(lens ...int) (sum uint64) {
	for _, l := range lens {
		sum += uint64(l)
	}
	return sum
}

func (idx rangeIndex) novelCount() int {
	return len(idx.novel)
}

func (idx rangeIndex) flatten(ctx context.Context) rangeIndex {
	defer trace.StartRegion(ctx, "flatten journal index").End()
	trace.Logf(ctx, "map index cached count", "%d", len(idx.cached))
	trace.Logf(ctx, "map index novel count", "%d", len(idx.novel))
	for a, r := range idx.novel {
		idx.cached[toAddr16(a)] = r
	}
	idx.novel = make(map[hash.Hash]Range, journalIndexDefaultMaxNovel)
	return idx
}
