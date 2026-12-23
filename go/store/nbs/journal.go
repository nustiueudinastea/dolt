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
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	filelocks "github.com/nustiueudinastea/dolt/go/libraries/utils/filelocks"
	"github.com/sirupsen/logrus"

	"github.com/nustiueudinastea/dolt/go/libraries/doltcore/dconfig"
	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

const (
	chunkJournalName = chunkJournalAddr // todo
)

// ErrDatabaseLocked indicates the database is currently locked by another Dolt process.
// This is returned when callers opt into fail-fast lock behavior for embedded usage.
var ErrDatabaseLocked = errors.New("the database is locked by another dolt process")

// reflogDisabled indicates whether access to the reflog has been disabled and if so, no chunk journal root references
// should be kept in memory. This is controlled by the DOLT_DISABLE_REFLOG env var and this var is ONLY written to
// during initialization. All access after initialization is read-only, so no additional locking is needed.
var reflogDisabled = false

// defaultReflogBufferSize controls how many of the most recent root references for root updates are kept in-memory.
// This default can be overridden by setting the DOLT_REFLOG_RECORD_LIMIT before Dolt starts.
const defaultReflogBufferSize = 5_000

func init() {
	if os.Getenv(dconfig.EnvDisableReflog) != "" {
		reflogDisabled = true
	}
}

// ChunkJournal is a persistence abstraction for a NomsBlockStore.
// It implements both manifest and tablePersister, durably writing
// both memTable persists and manifest updates to a single file.
type ChunkJournal struct {
	wr        *journalWriter
	backing   *journalManifest
	persister *fsTablePersister
	// writerMu serializes journal writer lifecycle (bootstrap, Persist, Open,
	// Update, UpdateGCGen, deferred retirement, reconciliation, and Close).
	// Lock order: nbs.mu -> writerMu -> persister.pruneMu -> manifestMu.
	writerMu sync.Mutex
	// manifestMu is a leaf mutex (strictly below nbs.mu, writerMu, and
	// persister.pruneMu) that serializes in-process manifest updates
	// (j.contents and j.backing flushes) with journaled table-file pruning and
	// directory sync. Neither nbs.mu, writerMu, nor persister.pruneMu may ever
	// be acquired while holding manifestMu.
	manifestMu sync.Mutex
	// backingUncertain is set when a backing-manifest update fails directory
	// sync after rename. While set, Close() releases resources without flushing
	// stale j.contents over the renamed backing manifest. Guarded by manifestMu.
	backingUncertain bool
	// gcDropPending is set only when backing.UpdateGCGen attempted to remove
	// journalAddr from the manifest and failed directory sync. Only then may
	// reconcileBackingManifest retire j.wr based on journalAddr's absence.
	// Guarded by manifestMu.
	gcDropPending bool
	// pendingCommitRoot and hasPendingCommitRoot record the root (including
	// hash.Hash{} for an empty-root commit) of an uncertain backing manifest
	// flush on a commit whose journal chunks were flushed (not yet
	// commitRootHash'd) before backing rename failed dir-sync or journal root
	// sync failed, so reconcileBackingManifest promotes those chunks instead of
	// discarding them. Guarded by manifestMu.
	pendingCommitRoot    hash.Hash
	hasPendingCommitRoot bool
	// retiringWr, retiringPath, and retiringHadUncommitted track a journalWriter
	// whose backing manifest no longer references journalAddr while callers
	// finish rebasing nbs.tables and draining readers, preserve retryable
	// close/unlink state if retirement fails, and carry whether the retiring
	// writer held uncommitted spills so expiredNovelWrites is surfaced.
	// Guarded by writerMu/manifestMu.
	retiringWr             *journalWriter
	retiringPath           string
	retiringHadUncommitted bool
	// orphanJournalUnreclaimed is set on platforms without directory sync
	// (Windows) when an obsolete chunk_journal file is left on disk because
	// the durable backing manifest omits journalAddr and destructive unlink is
	// unsupported. While set, Persist delegates to fsTablePersister so the
	// store remains writable without replaying or unlinking the orphan.
	// Guarded by manifestMu.
	orphanJournalUnreclaimed bool
	// reflogRingBuffer holds the most recent roots written to the chunk journal so that they can be
	// quickly loaded for reflog queries without having to re-read the journal file from disk.
	reflogRingBuffer *reflogRingBuffer
	path             string
	contents         manifestContents
}

var _ tablePersister = &ChunkJournal{}
var _ tableFilePersister = &ChunkJournal{}
var _ manifestGCGenUpdater = &ChunkJournal{}
var _ io.Closer = &ChunkJournal{}
var _ manifest = journalManifestWrapper{}

var errJournalHasChunk = errors.New("chunk journal contains chunk record")

// journalFileHasChunkRecords inspects |path| read-only without modifying it
// and stops on the first valid chunk record (O(1) on ordinary orphans).
// A zero-chunk journal file omitted from the backing manifest cannot resurrect
// collected chunks and is handled normally by bootstrapJournalWriter; any
// chunk-bearing journal file omitted from a durable backing manifest is an
// obsolete orphan (from GC retirement or an uncommitted spill crash) and must
// never be replayed.
func journalFileHasChunkRecords(ctx context.Context, path string) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	defer func() { _ = f.Close() }()

	_, err = processJournalRecords(ctx, path, f, false, 0, func(_ int64, r journalRec) error {
		if r.kind == chunkJournalRecKind {
			return errJournalHasChunk
		}
		return nil
	}, nil)
	if errors.Is(err, errJournalHasChunk) {
		return true, nil
	}
	return false, err
}

// |behavior| controls how fatal errors encountered during bootstrapping are handled; the
// NomsBlockStore is not yet constructed at this point, so callers pass FatalBehaviorError to
// fail store creation rather than crash the process.
func newChunkJournal(ctx context.Context, nbfVers, dir string, m *journalManifest, p *fsTablePersister, behavior dherrors.FatalBehavior, warningsCb func(error)) (*ChunkJournal, error) {
	PanicIfLoadingTableFilesDisabled()
	path, err := filepath.Abs(filepath.Join(dir, chunkJournalName))
	if err != nil {
		return nil, err
	}

	j := &ChunkJournal{path: path, backing: m, persister: p}
	j.contents.nbfVers = nbfVers
	j.reflogRingBuffer = newReflogRingBuffer(reflogBufferSize())

	ok, err := fileExists(path)
	if err != nil {
		return nil, err
	} else if ok {
		// If a durable backing manifest already exists and omits journalAddr
		// and the leftover journal contains chunk records (e.g. a GC swap
		// retired the journal or a spill crashed before the manifest referenced
		// it), do not replay those obsolete chunks. A zero-chunk journal file
		// cannot resurrect collected chunks and is handled directly by bootstrap.
		backingExists, backing, berr := m.ParseIfExists(ctx, &Stats{}, nil)
		if berr != nil {
			return nil, berr
		}
		if !backingExists || !containsJournalSpec(backing.specs) {
			hasChunks, herr := journalFileHasChunkRecords(ctx, path)
			if herr != nil {
				return nil, herr
			}
			if hasChunks {
				if !m.readOnly() {
					if serr := syncManifestDir(m.dir, "prune"); serr != nil {
						if !errors.Is(serr, ErrDirSyncUnsupported) {
							return nil, serr
						}
						// On platforms without directory sync (Windows), leave the
						// orphaned journal file unopened and fall back to table-file
						// persistence rather than replaying its collected chunks or
						// blocking writable opens and writes permanently.
						j.orphanJournalUnreclaimed = true
						if backingExists {
							j.contents = backing
						}
						return j, nil
					}
					if derr := deleteJournalAndIndexFiles(ctx, path); derr != nil {
						return nil, derr
					}
				}
				if backingExists {
					j.contents = backing
				}
				return j, nil
			}
		}
		// only bootstrap journalWriter if the journal file exists,
		// otherwise we wait to open in case we're cloning
		if err = j.bootstrapJournalWriter(ctx, behavior, warningsCb, false); err != nil {
			return nil, err
		}
	}
	return j, nil
}

func JournalParserLoggingWarningsCb(err error) {
	logrus.Error(err.Error())
}

// reflogBufferSize returns the size of the ring buffer to allocate to store in-memory roots references when
// new roots are written to a chunk journal. If reflog queries have been disabled, this function will return 0.
// If the default buffer size has been overridden via DOLT_REFLOG_RECORD_LIMIT, that value will be returned if
// it can be successfully parsed. Otherwise, the default buffer size will be returned.
func reflogBufferSize() int {
	if reflogDisabled {
		return 0
	}

	reflogBufferSize := defaultReflogBufferSize
	if limit := os.Getenv(dconfig.EnvReflogRecordLimit); limit != "" {
		i, err := strconv.Atoi(limit)
		if err != nil {
			logrus.Warnf("unable to parse integer value for %s from %s: %s",
				dconfig.EnvReflogRecordLimit, limit, err.Error())
		} else {
			if i <= 0 {
				reflogDisabled = true
			} else {
				reflogBufferSize = i
			}
		}
	}

	return reflogBufferSize
}

// bootstrapJournalWriter initializes the journalWriter, which manages access to the
// journal file for this ChunkJournal. The bootstrapping process differs depending
// on whether a journal file exists at startup time.
//
// If a journal file does not exist, we create one and commit a root hash record
// containing the root hash we read from the manifest file.
//
// If a journal file does exist, we process its records to build up an index of its
// resident chunks. Processing journal records is potentially accelerated by an index
// file (see indexRec). The journal file is the source of truth for latest root hash.
// As we process journal records, we keep track of the latest root hash record we see
// and update the manifest file with the last root hash we saw.
//
// |behavior| controls how fatal errors encountered while writing to the journal or manifest are
// handled (returned as an error vs. crashing the process); see dherrors.FatalBehavior.
//
// |warningsCb| is a callback function invoked if a recoverable parse error is encountered. Usually used
// for printing an error message to the user, but also used for fsck to report the error and exit with an error.
func (j *ChunkJournal) bootstrapJournalWriter(ctx context.Context, behavior dherrors.FatalBehavior, warningsCb func(error), forWrite bool) (err error) {
	var ok bool
	ok, err = fileExists(j.path)
	if err != nil {
		return err
	}

	canCreate := !j.backing.readOnly()

	if ok {
		// Never replay a leftover journal file whose address is absent from an
		// existing durable backing manifest.
		backingExists, backing, berr := j.backing.ParseIfExists(ctx, &Stats{}, nil)
		if berr != nil {
			return berr
		}
		if !backingExists || !containsJournalSpec(backing.specs) {
			hasChunks, herr := journalFileHasChunkRecords(ctx, j.path)
			if herr != nil {
				return herr
			}
			if hasChunks {
				if !canCreate {
					return errors.New("obsolete chunk journal present in read-only store")
				}
				if serr := syncManifestDir(j.backing.dir, "prune"); serr != nil {
					return serr
				}
				if derr := deleteJournalAndIndexFiles(ctx, j.path); derr != nil {
					return derr
				}
				ok = false
			}
		}
	}

	// If we fail the bootstrap, rollback to an uninitialized state
	// so that future accesses can try again. Keep |wr| local until
	// initialization completes so concurrent readers never observe a
	// half-initialized j.wr.
	var wr *journalWriter
	var created bool
	defer func() {
		if err == nil {
			return
		}
		err = errors.Join(err, j.abortBootstrap(ctx, wr, created))
	}()

	if canCreate && !ok { // create new journal file
		// Fail closed before creating chunk_journal when the backing manifest
		// carries an unrecoverable V5 appendix lock, so a rejected write cannot
		// leave behind a replayable root-only journal that breaks reopen.
		backingExists, backing, berr := j.backing.ParseIfExists(ctx, &Stats{}, nil)
		if berr != nil {
			return berr
		}
		if backingExists && backing.unrecoverableV5Appendix {
			return errors.New("cannot preserve unrecoverable V5 manifest appendix")
		}

		// Creating a journal is bounded work and its best to succeed if
		// we can once we start. Detach from the caller's context so its
		// cancelation doesn't cause us to fail half way through.
		ctx := context.WithoutCancel(ctx)

		wr, err = j.createProtectedJournalWriter(ctx)
		if err != nil {
			return err
		}
		created = true

		_, err = wr.bootstrapJournal(ctx, canCreate, j.reflogRingBuffer, warningsCb)
		if err != nil {
			return err
		}

		var contents manifestContents
		j.manifestMu.Lock()
		ok, contents, err = j.backing.ParseIfExists(ctx, &Stats{}, nil)
		if err == nil && ok {
			// write the current root hash to the journal file
			err = wr.commitRootHash(ctx, behavior, contents.root)
			if err == nil {
				j.contents = contents
			}
		}
		if err == nil {
			j.wr = wr
		}
		j.manifestMu.Unlock()
		return err
	}

	wr, ok, err = j.openProtectedJournalWriter(ctx)
	if err != nil {
		return err
	} else if !ok {
		return errors.New("missing chunk journal " + j.path)
	}

	// parse existing journal file
	root, hasRoot, err := wr.bootstrapJournalWithPresence(ctx, canCreate, j.reflogRingBuffer, warningsCb)
	if err != nil {
		return err
	}

	if !hasRoot {
		// The journal file exists but contains no root hash record. This can
		// happen if the process crashed after the journal file was created but
		// before its first root hash record was committed. In this case the
		// journal is not yet a source of truth for the root hash, so we fall
		// back to the root hash recorded in the manifest rather than truing-up
		// the manifest to the empty root.
		var contents manifestContents
		j.manifestMu.Lock()
		ok, contents, err = j.backing.ParseIfExists(ctx, &Stats{}, nil)
		if err == nil && ok {
			if canCreate && contents.unrecoverableV5Appendix {
				if !forWrite {
					// An empty journal file with no root record leaves the
					// backing manifest authoritative: serve the backing
					// manifest for reads without writing a root record, and
					// keep j.wr nil so writes fail closed on the V5 guard.
					j.contents = contents
					j.manifestMu.Unlock()
					j.persister.removeProtected(journalAddr)
					localWr := wr
					wr = nil
					return localWr.Close()
				}
				err = errors.New("cannot preserve unrecoverable V5 manifest appendix")
			} else if canCreate {
				// commit the manifest root to the journal so that it becomes a
				// valid source of truth for subsequent bootstraps.
				err = wr.commitRootHash(ctx, behavior, contents.root)
			}
			if err == nil {
				j.contents = contents
			}
		}
		if err == nil {
			j.wr = wr
		}
		j.manifestMu.Unlock()
		return err
	}

	j.manifestMu.Lock()
	mc, err := trueUpBackingManifest(ctx, behavior, root, j.backing)
	if err == nil {
		j.contents = mc
		j.wr = wr
	}
	j.manifestMu.Unlock()
	return err
}

// createProtectedJournalWriter creates the journal file and registers it in the
// persister's protected set.
func (j *ChunkJournal) createProtectedJournalWriter(ctx context.Context) (*journalWriter, error) {
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()
	wr, err := createJournalWriter(ctx, j.path)
	if err != nil {
		return nil, err
	}
	j.persister.addProtected(journalAddr)
	return wr, nil
}

// openProtectedJournalWriter opens the existing journal file and registers it in
// the persister's protected set. It returns false if the journal file does not
// exist.
func (j *ChunkJournal) openProtectedJournalWriter(ctx context.Context) (*journalWriter, bool, error) {
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()
	wr, ok, err := openJournalWriter(ctx, j.path)
	if err != nil {
		return nil, false, err
	} else if !ok {
		return nil, false, nil
	}
	j.persister.addProtected(journalAddr)
	return wr, true, nil
}

// the journal file is the source of truth for the root hash, true-up persisted manifest
func trueUpBackingManifest(ctx context.Context, behavior dherrors.FatalBehavior, root hash.Hash, backing *journalManifest) (manifestContents, error) {
	ok, mc, err := backing.ParseIfExists(ctx, &Stats{}, nil)
	if err != nil {
		return manifestContents{}, err
	} else if !ok {
		// If there is no backing manifest yet, we simply
		// return without any manifest contents. We can open a
		// newly created (cloned) journal file before the
		// manifest corresponding to its existence has been
		// created. |*ChunkJournal.ParseIfExists| forwards
		// to the backing store in the case that the loaded
		// manifest is currently empty, so eventually the
		// manifest will be created.
		return manifestContents{}, nil
	}

	// set our in-memory root to match the journal
	mc.root = root
	if backing.readOnly() {
		if !mc.unrecoverableV5Appendix {
			mc.lock = generateLockHash(mc.root, mc.specs, mc.appendix, nil)
		}
		return mc, nil
	}
	if mc.unrecoverableV5Appendix {
		return manifestContents{}, errors.New("cannot preserve unrecoverable V5 manifest appendix")
	}

	prev := mc.lock
	next := generateLockHash(mc.root, mc.specs, mc.appendix, nil)
	mc.lock = next

	mc, err = backing.Update(ctx, behavior, prev, mc, &Stats{}, nil)
	if err != nil {
		return manifestContents{}, err
	} else if mc.lock != next {
		return manifestContents{}, errOptimisticLockFailedTables
	} else if mc.root != root {
		return manifestContents{}, errOptimisticLockFailedRoot
	}
	// true-up succeeded
	return mc, nil
}

// IterateRoots iterates over the in-memory roots tracked by the ChunkJournal, from oldest root to newest root,
// and passes the root and associated timestamp to a callback function, |f|. If |f| returns an error, iteration
// is stopped and the error is returned.
func (j *ChunkJournal) IterateRoots(f func(root string, timestamp *time.Time) error) error {
	return j.reflogRingBuffer.Iterate(func(entry reflogRootHashEntry) error {
		// If we're reading a chunk journal written with an older version of Dolt, the root hash journal record may
		// not have a timestamp value, so we'll have a time.Time instance in its zero value. If we see this, pass
		// nil instead to signal to callers that there is no valid timestamp available.
		var pTimestamp *time.Time = nil
		if time.Time.IsZero(entry.timestamp) == false {
			pTimestamp = &entry.timestamp
		}

		return f(entry.root, pTimestamp)
	})
}

// Persist implements tablePersister.
func (j *ChunkJournal) Persist(ctx context.Context, behavior dherrors.FatalBehavior, mt *memTable, haver chunkReader, keeper keeperF, stats *Stats) (chunkSource, gcBehavior, error) {
	if j.backing.readOnly() {
		return nil, gcBehavior_Continue, errReadOnlyManifest
	}
	j.writerMu.Lock()
	j.manifestMu.Lock()
	useTablePersister := j.orphanJournalUnreclaimed
	j.manifestMu.Unlock()
	if !useTablePersister {
		if err := j.maybeInitLocked(ctx, behavior, JournalParserLoggingWarningsCb); err != nil {
			if errors.Is(err, ErrDirSyncUnsupported) {
				j.manifestMu.Lock()
				j.orphanJournalUnreclaimed = true
				j.manifestMu.Unlock()
				useTablePersister = true
			} else {
				j.writerMu.Unlock()
				return nil, gcBehavior_Continue, err
			}
		}
	}
	if useTablePersister {
		j.writerMu.Unlock()
		return j.persister.Persist(ctx, behavior, mt, haver, keeper, stats)
	}
	defer j.writerMu.Unlock()

	for i := range mt.order {
		mt.order[i].has = false
	}
	if haver != nil {
		sort.Sort(hasRecordByPrefix(mt.order)) // hasMany() requires addresses to be sorted.
		if _, gcb, err := haver.hasMany(mt.order, keeper); err != nil {
			return nil, gcBehavior_Continue, err
		} else if gcb != gcBehavior_Continue {
			return nil, gcb, nil
		}
		sort.Sort(hasRecordByOrder(mt.order)) // restore "insertion" order for write
	}

	j.manifestMu.Lock()
	wr := j.wr
	j.manifestMu.Unlock()
	if wr == nil {
		return nil, gcBehavior_Continue, errors.New("chunk journal writer is not initialized")
	}

	mark := wr.markUncommittedBatch()
	for _, record := range mt.order {
		if record.has {
			continue
		}
		cc, err := chunkToCompressedChunk(chunks.NewChunkWithHash(*record.a, mt.chunks[*record.a]))
		if err == nil {
			err = wr.writeCompressedChunk(ctx, behavior, cc)
		}
		if err != nil {
			wr.rollbackUncommittedBatch(mark)
			return nil, gcBehavior_Continue, err
		}
	}
	return journalChunkSource{journal: wr}, gcBehavior_Continue, nil
}

// ConjoinAll implements tablePersister.
func (j *ChunkJournal) ConjoinAll(ctx context.Context, behavior dherrors.FatalBehavior, sources chunkSources, stats *Stats) (chunkSource, cleanupFunc, error) {
	if j.backing.readOnly() {
		return nil, nil, errReadOnlyManifest
	}
	return j.persister.ConjoinAll(ctx, behavior, sources, stats)
}

// Open implements tablePersister.
func (j *ChunkJournal) Open(ctx context.Context, name hash.Hash, chunkCount uint32, opts openOpts, stats *Stats) (chunkSource, error) {
	if name == journalAddr {
		j.writerMu.Lock()
		defer j.writerMu.Unlock()
		if opts.deepValidate {
			// Manifest admission (UpdateManifest / UpdateManifestWithAppendix /
			// AddTableFilesToManifest) must never manufacture an empty
			// replacement journal writer after GC retirement; require an
			// already-active writer containing committed chunks.
			j.manifestMu.Lock()
			wr := j.wr
			j.manifestMu.Unlock()
			if wr == nil || !wr.isOpen() || wr.committedCount64() == 0 {
				return nil, ErrTableFileNotFound
			}
			return journalChunkSource{journal: wr}, nil
		}
		// Open is a tablePersister method with no FatalBehavior parameter; if it has to
		// bootstrap the journal, fail with an error rather than crashing the process.
		if err := j.maybeInitLocked(ctx, dherrors.FatalBehaviorError, JournalParserLoggingWarningsCb); err != nil {
			return nil, err
		}
		j.manifestMu.Lock()
		wr := j.wr
		j.manifestMu.Unlock()
		return journalChunkSource{journal: wr}, nil
	}
	return j.persister.Open(ctx, name, chunkCount, opts, stats)
}

// Exists implements tablePersister.
func (j *ChunkJournal) Exists(ctx context.Context, name string, chunkCount uint32, stats *Stats) (bool, io.Closer, error) {
	return j.persister.Exists(ctx, name, chunkCount, stats)
}

// PruneTableFiles implements tablePersister.
func (j *ChunkJournal) PruneTableFiles(ctx context.Context) error {
	return j.pruneTableFilesWithKeepers(ctx, nil, nil)
}

// pruneTableFilesWithKeepers serializes journaled table-file pruning with
// in-process manifest publication via the leaf lock j.manifestMu.
func (j *ChunkJournal) pruneTableFilesWithKeepers(ctx context.Context, upstream hash.HashSet, onlyCandidates []string) error {
	if j.backing.readOnly() {
		return errReadOnlyManifest
	}
	lock := func(ctx context.Context) (hash.HashSet, func() error, error) {
		j.manifestMu.Lock()
		exists, backingContents, err := j.backing.ParseIfExists(ctx, &Stats{}, nil)
		if err != nil {
			j.manifestMu.Unlock()
			return nil, nil, err
		}
		keep := make(hash.HashSet, len(upstream)+len(backingContents.specs)+len(j.contents.specs))
		maps.Copy(keep, upstream)
		if exists {
			addSpecsAndAppendix(keep, backingContents)
		}
		addSpecsAndAppendix(keep, j.contents)
		return keep, func() error {
			j.manifestMu.Unlock()
			return nil
		}, nil
	}
	return j.persister.pruneWithKeepers(ctx, onlyCandidates, lock)
}

func (j *ChunkJournal) syncDir() error {
	j.manifestMu.Lock()
	defer j.manifestMu.Unlock()
	return syncManifestDir(j.backing.dir, "prune")
}

func (j *ChunkJournal) hasUnsyncedData() bool {
	j.manifestMu.Lock()
	wr := j.wr
	j.manifestMu.Unlock()
	if wr == nil {
		return false
	}
	return wr.hasUnsyncedData()
}

func (j *ChunkJournal) hasUncommitted() bool {
	j.manifestMu.Lock()
	wr := j.wr
	retiringUncommitted := j.retiringHadUncommitted
	j.manifestMu.Unlock()
	if retiringUncommitted {
		return true
	}
	return wr != nil && wr.hasUncommitted()
}

func (j *ChunkJournal) consumeRetiringUncommitted() bool {
	j.manifestMu.Lock()
	had := j.retiringHadUncommitted
	j.retiringHadUncommitted = false
	j.manifestMu.Unlock()
	return had
}

func (j *ChunkJournal) discardUncommitted() error {
	j.writerMu.Lock()
	defer j.writerMu.Unlock()
	j.manifestMu.Lock()
	wr := j.wr
	j.manifestMu.Unlock()
	if wr == nil {
		return nil
	}
	return wr.discardUncommitted()
}

func (j *ChunkJournal) hasPendingReconcile() bool {
	j.manifestMu.Lock()
	pending := j.backingUncertain || j.gcDropPending || j.retiringWr != nil || j.retiringPath != ""
	wr := j.wr
	j.manifestMu.Unlock()
	if pending {
		return true
	}
	return wr != nil && wr.hasDirtyTail()
}

func (j *ChunkJournal) contentsLock() hash.Hash {
	j.manifestMu.Lock()
	defer j.manifestMu.Unlock()
	return j.contents.lock
}

// durableRoot returns the authoritative durable root without rebasing tables or
// draining unlocked readers. When backing-manifest state is uncertain and an
// active journal writer's committed root disagrees with the backing manifest
// (so immediate restart would replay a different root), durableRoot returns an
// error until reconciliation aligns both durable records.
func (j *ChunkJournal) durableRoot(ctx context.Context, stats *Stats) (hash.Hash, error) {
	j.manifestMu.Lock()
	uncertain := j.backingUncertain || j.gcDropPending
	readBacking := uncertain || j.wr == nil || j.contents.lock.IsEmpty()
	wr := j.wr
	root := j.contents.root
	j.manifestMu.Unlock()
	if wr != nil && wr.hasDirtyTail() {
		return hash.Hash{}, errors.New("chunk journal has unsynced or unrecovered tail; rebase required")
	}
	if !readBacking {
		return root, nil
	}
	exists, backing, err := j.backing.ParseIfExists(ctx, stats, nil)
	if err != nil {
		return hash.Hash{}, err
	}
	if !exists {
		return hash.Hash{}, nil
	}
	if uncertain && wr != nil {
		wrRoot, wrHasRoot := wr.lastCommittedRoot()
		if wrHasRoot && (containsJournalSpec(backing.specs) || wr.committedCount64() == 0) {
			if wrRoot != backing.root {
				return hash.Hash{}, errors.New("chunk journal root disagrees with backing manifest; rebase required")
			}
		}
	}
	return backing.root, nil
}

func (j *ChunkJournal) discardCount() uint64 {
	j.manifestMu.Lock()
	wr := j.wr
	j.manifestMu.Unlock()
	if wr == nil {
		return 0
	}
	return wr.getDiscardCount()
}

func (j *ChunkJournal) isActiveWriter(wr *journalWriter) bool {
	if wr == nil {
		return false
	}
	j.manifestMu.Lock()
	active := j.wr == wr
	j.manifestMu.Unlock()
	if !active {
		return false
	}
	return wr.isOpen()
}

// reconcileBackingManifest aligns j.contents (and j.wr) with the durable
// on-disk backing manifest after an uncertain backing-manifest update.
// On an ordinary table-rebase retry where backing state was not uncertain, it
// leaves the authoritative journal root untouched and only surfaces any
// already-parked deferred writer retirement (and resolves any dirty tail).
// If the durable backing manifest dropped the chunk journal, j.wr is parked in
// j.retiringWr and a deferred retirement callback is returned so callers can
// rebase nbs.tables and drain readers before closing/deleting the journal file.
// Lock order: j.writerMu -> ftp.pruneMu.RLock() -> j.manifestMu.Lock().
func (j *ChunkJournal) reconcileBackingManifest(ctx context.Context) (reconciled bool, retire func(context.Context) error, err error) {
	j.writerMu.Lock()
	defer j.writerMu.Unlock()
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()

	var needRetire bool
	var truncateReflog bool
	err = func() error {
		j.manifestMu.Lock()
		defer j.manifestMu.Unlock()

		// Only adopt the on-disk backing manifest when a prior backing-manifest
		// publication left backing state uncertain (directory sync failure,
		// post-flush commitRootHash failure, or interrupted GC journal drop).
		// On an ordinary table-rebase retry, j.contents / j.wr already hold the
		// authoritative journal root while j.backing may legitimately lag by
		// root-only commits.
		if !j.backingUncertain && !j.gcDropPending {
			if j.wr != nil && j.wr.hasDirtyTail() {
				if err := j.wr.clearFailedRootTail(); err != nil {
					return err
				}
			}
			needRetire = j.retiringWr != nil || j.retiringPath != ""
			return nil
		}

		exists, backing, err := j.backing.ParseIfExists(ctx, &Stats{}, nil)
		if err != nil {
			return err
		}
		if !exists {
			if j.wr != nil && (j.gcDropPending || j.wr.committedCount64() > 0) {
				// First journal commit synced chunks into chunk_journal before
				// failing prior to creating the backing manifest; retire the
				// unreferenced writer so those chunks cannot reattach later.
				if j.wr.hasUncommitted() {
					j.retiringHadUncommitted = true
				}
				j.retiringWr = j.wr
				j.wr = nil
				reconciled = true
				truncateReflog = true
			} else if j.wr != nil && j.wr.hasDirtyTail() {
				if err := j.wr.clearFailedRootTail(); err != nil {
					return err
				}
			}
			j.backingUncertain = false
			j.gcDropPending = false
			j.pendingCommitRoot = hash.Hash{}
			j.hasPendingCommitRoot = false
			needRetire = j.retiringWr != nil || j.retiringPath != ""
			return nil
		}
		if j.wr != nil && !containsJournalSpec(backing.specs) && (j.gcDropPending || j.wr.committedCount64() > 0) {
			// Process pending GC writer retirement (even if a repeated GC kept
			// the same manifest lock and gcGen) or retire a writer whose initial
			// commit wrote to chunk_journal before backing.Update failed prior
			// to rename.
			if j.wr.hasUncommitted() {
				j.retiringHadUncommitted = true
			}
			j.retiringWr = j.wr
			j.wr = nil
			j.contents = backing
			reconciled = true
			truncateReflog = true
		} else if backing.lock != j.contents.lock || backing.gcGen != j.contents.gcGen || (j.wr != nil && (j.wr.lastRoot() != backing.root || j.wr.hasDirtyTail())) {
			if j.wr != nil && j.wr.lastRoot() != backing.root {
				// Record the adopted backing root only when the journal root
				// actually lags backing. Unless backing.root matches a pending
				// commit whose chunks were flushed before backing rename,
				// discard any uncommitted spills first so adopting the backing
				// root never promotes an unrelated spill.
				if !j.hasPendingCommitRoot || backing.root != j.pendingCommitRoot {
					if err := j.wr.discardUncommitted(); err != nil {
						return err
					}
				} else if j.wr.hasDirtyTail() {
					if err := j.wr.clearFailedRootTail(); err != nil {
						return err
					}
				}
				if err := j.wr.commitRootHash(ctx, dherrors.FatalBehaviorError, backing.root); err != nil {
					return err
				}
			} else if j.wr != nil && j.wr.hasDirtyTail() {
				if err := j.wr.clearFailedRootTail(); err != nil {
					return err
				}
			}
			if backing.gcGen != j.contents.gcGen {
				truncateReflog = true
			}
			j.contents = backing
			reconciled = true
		}
		j.backingUncertain = false
		j.gcDropPending = false
		j.pendingCommitRoot = hash.Hash{}
		j.hasPendingCommitRoot = false
		needRetire = j.retiringWr != nil || j.retiringPath != ""
		return nil
	}()
	if err != nil {
		return false, nil, err
	}
	if truncateReflog && !reflogDisabled {
		j.reflogRingBuffer.Truncate()
	}
	if needRetire {
		return reconciled, j.retireDeferredWriter, nil
	}
	return reconciled, nil, nil
}

// retireDeferredWriter closes and deletes a journalWriter parked by
// updateGCGenDeferDrop or reconcileBackingManifest. It holds j.writerMu across
// the entire durability barrier + physical close+unlink so no concurrent
// maybeInit can reopen the retiring file, and preserves retryable state on
// error so subsequent retries complete cleanup.
func (j *ChunkJournal) retireDeferredWriter(ctx context.Context) error {
	j.writerMu.Lock()
	defer j.writerMu.Unlock()
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()

	j.manifestMu.Lock()
	hasWork := j.retiringWr != nil || j.retiringPath != ""
	j.manifestMu.Unlock()
	if !hasWork {
		return nil
	}

	// Enforce the destructive-prune durability barrier before unlinking the
	// retired journal (fails closed on POSIX dir-sync failure; on platforms
	// without directory sync such as Windows, close the writer without unlinking
	// and fall back to table-file persistence via orphanJournalUnreclaimed).
	if err := syncManifestDir(j.backing.dir, "prune"); err != nil {
		if !errors.Is(err, ErrDirSyncUnsupported) {
			return err
		}
		j.manifestMu.Lock()
		curr := j.retiringWr
		j.manifestMu.Unlock()
		if curr != nil {
			if curr.committedCount64() == 0 {
				// Root-only journal: no manifest version needs chunks from this
				// file, and backing already holds the retired root. Truncating
				// the existing inode avoids stale root replay rolling back
				// future table-file commits on reopen without needing dir sync.
				if terr := curr.truncateToEmpty(); terr != nil {
					return terr
				}
			}
			if cerr := curr.Close(); cerr != nil {
				return cerr
			}
		}
		j.manifestMu.Lock()
		j.retiringWr = nil
		j.retiringPath = ""
		j.orphanJournalUnreclaimed = true
		j.manifestMu.Unlock()
		j.persister.removeProtected(journalAddr)
		return nil
	}

	j.manifestMu.Lock()
	curr := j.retiringWr
	j.manifestMu.Unlock()
	if curr != nil {
		if err := curr.Close(); err != nil {
			return err
		}
		j.manifestMu.Lock()
		j.retiringWr = nil
		j.retiringPath = curr.path
		j.manifestMu.Unlock()
	}

	j.manifestMu.Lock()
	path := j.retiringPath
	j.manifestMu.Unlock()
	if path != "" {
		if err := deleteJournalAndIndexFiles(ctx, path); err != nil {
			return err
		}
		j.manifestMu.Lock()
		j.retiringPath = ""
		j.manifestMu.Unlock()
		j.persister.removeProtected(journalAddr)
	}
	return nil
}

func noteJournalBackingDirSyncErr(j *ChunkJournal, err error) {
	var dirSyncErr *manifestDirSyncError
	if errors.As(err, &dirSyncErr) {
		j.backingUncertain = true
	}
}

func (j *ChunkJournal) Path() string {
	return filepath.Dir(j.path)
}

func (j *ChunkJournal) CopyTableFile(ctx context.Context, r io.Reader, fileId string, _ uint64, _ uint64) (io.Closer, error) {
	if j.backing.readOnly() {
		return nil, errReadOnlyManifest
	}
	// we are always using an fsTablePersister, and know that implementation ignores the fileSz and splitOffset.
	// Should this ever change in the future, those parameters should be passed through.
	return j.persister.CopyTableFile(ctx, r, fileId, 0, 0)
}

// Name implements manifest.
func (j *ChunkJournal) Name() string {
	return j.path
}

// Update implements manifest for maintenance operations (conjoin, table
// imports, appendix updates). It never writes a root hash record past
// uncommitted journal spills when the root is unchanged.
func (j *ChunkJournal) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	mc, _, err := j.updateWithApplied(ctx, behavior, lastLock, next, stats, writeHook)
	return mc, err
}

func (j *ChunkJournal) updateWithApplied(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, bool, error) {
	return j.updateInternal(ctx, behavior, lastLock, next, stats, writeHook, false)
}

func (j *ChunkJournal) updateCommitWithApplied(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, bool, error) {
	return j.updateInternal(ctx, behavior, lastLock, next, stats, writeHook, true)
}

func (j *ChunkJournal) updateInternal(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error, isCommit bool) (manifestContents, bool, error) {
	j.writerMu.Lock()
	defer j.writerMu.Unlock()
	j.manifestMu.Lock()
	defer j.manifestMu.Unlock()

	if j.backing.readOnly() {
		return j.contents, false, errReadOnlyManifest
	}

	if j.wr == nil {
		if containsJournalSpec(next.specs) {
			return manifestContents{}, false, fmt.Errorf("%w: chunk journal writer is not active", ErrManifestSpecMissingTableFile)
		}
		// pass the update to |j.backing| if the journal is not initialized
		mc, applied, err := j.backing.updateWithApplied(ctx, behavior, lastLock, next, stats, writeHook)
		if err != nil {
			noteJournalBackingDirSyncErr(j, err)
		} else {
			j.contents = mc
		}
		return mc, applied, err
	}

	if j.contents.gcGen != next.gcGen {
		return manifestContents{}, false, errors.New("use UpdateGCGen to update GC generation")
	} else if j.contents.lock != lastLock {
		return j.contents, false, nil // |next| is stale
	}

	if writeHook != nil {
		if err := writeHook(); err != nil {
			return manifestContents{}, false, err
		}
	}

	// Flush to the backing manifest whenever the table file set or appendix
	// changes, whenever a root change omits journalAddr (e.g. a 0-chunk
	// journal after duplicate puts, which newChunkJournal discards on reopen),
	// or whenever transitioning to an empty root (which bootstrapJournalWriter
	// resolves from j.backing on reopen).
	backingNeedsFlush := !equalSpecs(j.contents.specs, next.specs) ||
		!equalSpecs(j.contents.appendix, next.appendix) ||
		(j.contents.root != next.root && (!containsJournalSpec(next.specs) || next.root.IsEmpty()))

	if !isCommit {
		// Maintenance updates (conjoin, AddTableFilesToManifest, UpdateManifest,
		// OverwriteStoreManifest) never commit unrelated uncommitted spills.
		addingJournal := containsJournalSpec(next.specs) && !containsJournalSpec(j.contents.specs)
		removingJournal := containsJournalSpec(j.contents.specs) && !containsJournalSpec(next.specs)
		if addingJournal && j.wr.committedCount64() == 0 {
			return manifestContents{}, false, fmt.Errorf("%w: chunk journal has no committed chunks", ErrManifestSpecMissingTableFile)
		}
		// If a maintenance update changes root (e.g. OverwriteStoreManifest),
		// discard uncommitted spills BEFORE flushing or writing the root record.
		if j.contents.root != next.root {
			if err := j.wr.discardUncommitted(); err != nil {
				return manifestContents{}, false, err
			}
		}
		if backingNeedsFlush {
			if addingJournal {
				if err := j.wr.flushAndSync(ctx, behavior); err != nil {
					return manifestContents{}, false, err
				}
				if err := syncManifestDir(j.backing.dir, "table_rename"); err != nil {
					return manifestContents{}, false, err
				}
			}
			if err := j.flushToBackingManifest(ctx, behavior, next, stats); err != nil {
				noteJournalBackingDirSyncErr(j, err)
				if removingJournal && j.backingUncertain {
					j.gcDropPending = true
				}
				return manifestContents{}, false, err
			}
		}
		if removingJournal {
			// A manifest transition removed journalAddr (e.g., appendix
			// replacement or OverwriteStoreManifest); retire j.wr so previously
			// committed journal chunks cannot be reattached and republished.
			if j.wr.hasUncommitted() {
				j.retiringHadUncommitted = true
			}
			j.retiringWr = j.wr
			j.wr = nil
			j.contents = next
			if !reflogDisabled {
				j.reflogRingBuffer.Truncate()
			}
			return j.contents, true, nil
		}
		if j.contents.root != next.root {
			prevCommittedOff := j.wr.committedOffset()
			if err := j.wr.commitRootHash(ctx, behavior, next.root); err != nil {
				if backingNeedsFlush {
					j.backingUncertain = true
				} else if j.wr.committedOffset() > prevCommittedOff {
					// syncData already durably wrote next.root to chunk_journal before
					// an auxiliary journal.idx error; advance j.contents to match disk.
					j.contents = next
				}
				return manifestContents{}, false, err
			}
		}
		j.contents = next
		return j.contents, true, nil
	}

	// Commit path:
	// - When first adding journalAddr to the backing manifest
	//   (!containsJournalSpec(j.contents.specs) && containsJournalSpec(next.specs)),
	//   backing already holds the last acknowledged root (no un-flushed
	//   journal-only commit can exist). Commit [chunks, root] to chunk_journal
	//   FIRST so crash/dir-sync recovery after backing rename has the chunks
	//   and root durably committed behind committedOff (never truncated by
	//   oldGen invalidation).
	// - When journalAddr is ALREADY in j.contents.specs (e.g. Commit(empty, B)
	//   or a spec change after journal-only commit B), flush backing FIRST so
	//   a pre-rename backing failure leaves j.wr at acknowledged root B with
	//   backingUncertain=false instead of rolling back to stale backing root A.
	if !containsJournalSpec(j.contents.specs) && containsJournalSpec(next.specs) {
		if err := syncManifestDir(j.backing.dir, "table_rename"); err != nil {
			return manifestContents{}, false, err
		}
		if err := j.wr.commitRootHash(ctx, behavior, next.root); err != nil {
			// If syncData succeeded and promoted chunks into wr.ranges before an
			// auxiliary index error returned, mark backingUncertain so recovery
			// retires the unreferenced writer rather than preserving those chunks.
			if j.wr.committedCount64() > 0 {
				j.backingUncertain = true
			}
			return manifestContents{}, false, err
		}
		if err := j.flushToBackingManifest(ctx, behavior, next, stats); err != nil {
			noteJournalBackingDirSyncErr(j, err)
			j.backingUncertain = true
			return manifestContents{}, false, err
		}
	} else {
		flushedBacking := false
		if backingNeedsFlush {
			if containsJournalSpec(next.specs) {
				if err := j.wr.flushAndSync(ctx, behavior); err != nil {
					return manifestContents{}, false, err
				}
				if err := syncManifestDir(j.backing.dir, "table_rename"); err != nil {
					return manifestContents{}, false, err
				}
			}
			if err := j.flushToBackingManifest(ctx, behavior, next, stats); err != nil {
				noteJournalBackingDirSyncErr(j, err)
				if j.backingUncertain {
					j.pendingCommitRoot = next.root
					j.hasPendingCommitRoot = true
				}
				return manifestContents{}, false, err
			}
			flushedBacking = true
		}
		prevCommittedOff := j.wr.committedOffset()
		if err := j.wr.commitRootHash(ctx, behavior, next.root); err != nil {
			if flushedBacking {
				j.backingUncertain = true
				j.pendingCommitRoot = next.root
				j.hasPendingCommitRoot = true
			} else if j.wr.committedOffset() > prevCommittedOff {
				// syncData already durably published next to chunk_journal before
				// an auxiliary journal.idx error; advance j.contents so subsequent
				// reads/rebases observe the landed commit rather than overwriting it.
				j.contents = next
				if !reflogDisabled {
					j.reflogRingBuffer.Push(reflogRootHashEntry{
						root:      next.root.String(),
						timestamp: time.Now(),
					})
				}
			}
			return manifestContents{}, false, err
		}
	}
	j.contents = next

	// Update the in-memory structures so that the ChunkJournal can be queried for reflog data
	if !reflogDisabled {
		j.reflogRingBuffer.Push(reflogRootHashEntry{
			root:      next.root.String(),
			timestamp: time.Now(),
		})
	}

	return j.contents, true, nil
}

// UpdateGCGen implements manifestGCGenUpdater.
func (j *ChunkJournal) UpdateGCGen(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	latest, retire, _, err := j.updateGCGenDeferDrop(ctx, behavior, lastLock, next, stats, writeHook)
	if err != nil {
		return latest, err
	}
	if retire != nil {
		if err = retire(ctx); err != nil {
			return manifestContents{}, dherrors.Fatalf(behavior, "%w: error dropping journal writer during UpdateGCGen", err)
		}
	}
	return latest, nil
}

// updateGCGenDeferDrop updates the GC generation in the backing manifest and,
// if the journal is no longer in the resulting table set, detaches j.wr into
// j.retiringWr without physically closing it yet. |gcSwapAttempted| reports
// whether execution reached backing.UpdateGCGen (false when the preparatory
// flushToBackingManifest failed before attempting the GC swap).
func (j *ChunkJournal) updateGCGenDeferDrop(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, func(context.Context) error, bool, error) {
	// Acquire writerMu -> pruneMu.RLock -> manifestMu so writer bootstrap,
	// use, and retirement are strictly serialized in the permitted lock order.
	j.writerMu.Lock()
	defer j.writerMu.Unlock()
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()

	latest, updated, needRetire, gcSwapAttempted, err := func() (manifestContents, bool, bool, bool, error) {
		j.manifestMu.Lock()
		defer j.manifestMu.Unlock()

		if j.backing.readOnly() {
			return j.contents, false, false, false, errReadOnlyManifest
		} else if j.wr == nil {
			// pass the update to |j.backing| if the journal is not initialized
			mc, err := j.backing.UpdateGCGen(ctx, behavior, lastLock, next, stats, writeHook)
			if err != nil {
				noteJournalBackingDirSyncErr(j, err)
			} else {
				j.contents = mc
			}
			return mc, false, false, true, err
		} else if j.contents.lock != lastLock {
			return j.contents, false, false, false, nil // |next| is stale
		}

		// UpdateGCGen below cannot update the root hash, only the GC generation
		// flush |j.contents| with the latest root hash here
		if err := j.flushToBackingManifest(ctx, behavior, j.contents, stats); err != nil {
			noteJournalBackingDirSyncErr(j, err)
			return manifestContents{}, false, false, false, err
		}

		latest, err := j.backing.UpdateGCGen(ctx, behavior, j.contents.lock, next, stats, writeHook)
		if err != nil {
			noteJournalBackingDirSyncErr(j, err)
			var dirSyncErr *manifestDirSyncError
			if errors.As(err, &dirSyncErr) && !containsJournalSpec(next.specs) {
				j.gcDropPending = true
			}
			return manifestContents{}, false, false, true, err
		} else if latest.root == next.root {
			j.contents = next // success
		}
		var retire bool
		if !containsJournalSpec(latest.specs) {
			j.retiringWr = j.wr
			j.wr = nil
			retire = true
		}
		return latest, true, retire, true, nil
	}()
	if err != nil || !updated {
		return latest, nil, gcSwapAttempted, err
	}

	// Truncate the in-memory root and root timestamp metadata
	if !reflogDisabled {
		j.reflogRingBuffer.Truncate()
	}

	if needRetire {
		return latest, j.retireDeferredWriter, true, nil
	}
	return latest, nil, true, nil
}

// flushToBackingManifest attempts to update the backing file manifest with |next|. This is necessary
// when making manifest updates other than root hash updates (adding new table files, updating GC gen, etc).
func (j *ChunkJournal) flushToBackingManifest(ctx context.Context, behavior dherrors.FatalBehavior, next manifestContents, stats *Stats) error {
	_, prev, err := j.backing.ParseIfExists(ctx, stats, nil)
	if err != nil {
		return err
	}
	if prev.unrecoverableV5Appendix {
		return errors.New("cannot preserve unrecoverable V5 manifest appendix")
	}
	var mc manifestContents
	mc, err = j.backing.Update(ctx, behavior, prev.lock, next, stats, nil)
	if err != nil {
		return err
	} else if mc.lock != next.lock {
		return errOptimisticLockFailedTables
	}
	return nil
}

// abortBootstrap returns the ChunkJournal to its uninitialized state
// after a failed bootstrapJournalWriter. A later call will be
// responsible for boostraping. |created| says whether the failed call
// made the journal file, in which case we should delete it as part of
// cleanup.
func (j *ChunkJournal) abortBootstrap(ctx context.Context, wr *journalWriter, created bool) error {
	if wr == nil {
		return nil
	}
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()
	j.manifestMu.Lock()
	if j.wr == wr {
		j.wr = nil
	}
	j.manifestMu.Unlock()
	defer j.persister.removeProtected(journalAddr)
	if !created && !reflogDisabled {
		// A retry replays the journal from the beginning, so drop the roots this
		// attempt collected rather than recording them twice.
		j.reflogRingBuffer.Truncate()
	}
	if err := wr.closeDescriptorsOnly(); err != nil {
		return err
	}
	if created {
		return deleteJournalAndIndexFiles(ctx, wr.path)
	}
	return nil
}

func (j *ChunkJournal) dropJournalWriter(ctx context.Context) error {
	j.writerMu.Lock()
	defer j.writerMu.Unlock()
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()
	j.manifestMu.Lock()
	curr := j.wr
	j.manifestMu.Unlock()
	if curr == nil {
		return nil
	}
	if err := syncManifestDir(j.backing.dir, "prune"); err != nil {
		if !errors.Is(err, ErrDirSyncUnsupported) {
			return err
		}
		if curr.committedCount64() == 0 {
			if terr := curr.truncateToEmpty(); terr != nil {
				return terr
			}
		}
		if cerr := curr.Close(); cerr != nil {
			return cerr
		}
		j.manifestMu.Lock()
		j.wr = nil
		j.orphanJournalUnreclaimed = true
		j.manifestMu.Unlock()
		j.persister.removeProtected(journalAddr)
		return nil
	}
	if err := curr.Close(); err != nil {
		return err
	}
	j.manifestMu.Lock()
	j.wr = nil
	j.retiringPath = curr.path
	j.manifestMu.Unlock()
	if err := deleteJournalAndIndexFiles(ctx, curr.path); err != nil {
		return err
	}
	j.manifestMu.Lock()
	j.retiringPath = ""
	j.manifestMu.Unlock()
	j.persister.removeProtected(journalAddr)
	return nil
}

// ParseIfExists implements manifest.
func (j *ChunkJournal) ParseIfExists(ctx context.Context, stats *Stats, readHook func() error) (ok bool, mc manifestContents, err error) {
	j.manifestMu.Lock()
	defer j.manifestMu.Unlock()
	if j.wr == nil || j.contents.lock.IsEmpty() {
		// parse contents from |j.backing| if the journal or manifest contents
		// have not yet been initialized
		return j.backing.ParseIfExists(ctx, stats, readHook)
	}
	if readHook != nil {
		if err = readHook(); err != nil {
			return false, manifestContents{}, err
		}
	}
	ok, mc = true, j.contents
	return
}

func (j *ChunkJournal) maybeInit(ctx context.Context, behavior dherrors.FatalBehavior, warningsCb func(error)) error {
	j.writerMu.Lock()
	defer j.writerMu.Unlock()
	return j.maybeInitLocked(ctx, behavior, warningsCb)
}

func (j *ChunkJournal) maybeInitLocked(ctx context.Context, behavior dherrors.FatalBehavior, warningsCb func(error)) (err error) {
	j.manifestMu.Lock()
	initialized := j.wr != nil
	retiring := j.retiringWr != nil || j.retiringPath != ""
	j.manifestMu.Unlock()
	if retiring {
		return errors.New("chunk journal writer retirement pending reconciliation")
	}
	if !initialized {
		err = j.bootstrapJournalWriter(ctx, behavior, warningsCb, true)
	}
	return
}

// Close implements io.Closer. It closes the journal writer and flushes the
// latest root to the backing manifest unless a prior backing-manifest update
// failed directory sync (in which case flushing stale j.contents would
// overwrite the renamed backing manifest). It does not release the backing
// manifest's file lock; that is done by journalManifestWrapper.Close, which a
// NomsBlockStore invokes through the manifest interface. When a ChunkJournal is
// constructed and closed directly (e.g. in tests), callers must also close
// |j.backing| to release the lock.
func (j *ChunkJournal) Close() (err error) {
	j.writerMu.Lock()
	defer j.writerMu.Unlock()
	j.persister.pruneMu.RLock()
	defer j.persister.pruneMu.RUnlock()

	j.manifestMu.Lock()
	retiring := j.retiringWr
	retiringPath := j.retiringPath
	j.retiringWr = nil
	var closedWr bool
	if j.wr != nil {
		cerr := j.wr.Close()
		if err == nil {
			err = cerr
		}
		j.wr = nil
		closedWr = true
		// Flush the latest root to the backing manifest only when no
		// backing-manifest update is awaiting directory-sync recovery.
		if !j.backingUncertain && !j.backing.readOnly() && !j.contents.lock.IsEmpty() {
			// Let caller implement FatalBehavior.
			ferr := j.flushToBackingManifest(context.Background(), dherrors.FatalBehaviorError, j.contents, &Stats{})
			if err == nil {
				err = ferr
			}
		}
	}
	j.manifestMu.Unlock()
	if closedWr {
		j.persister.removeProtected(journalAddr)
	}

	if retiring != nil {
		rerr := retiring.Close()
		if err == nil {
			err = rerr
		}
		if retiringPath == "" {
			retiringPath = retiring.path
		}
	}
	if retiringPath != "" {
		// Best-effort cleanup of the retired journal file when the durability
		// barrier succeeds; if sync or unlink fails, newChunkJournal resolves
		// any leftover file against the durable backing manifest on reopen.
		if serr := syncManifestDir(j.backing.dir, "prune"); serr == nil {
			if derr := deleteJournalAndIndexFiles(context.Background(), retiringPath); derr == nil {
				j.manifestMu.Lock()
				j.retiringPath = ""
				j.manifestMu.Unlock()
			}
		}
		j.persister.removeProtected(journalAddr)
	}
	return err
}

func (j *ChunkJournal) Teardown(ctx context.Context) error {
	return nil
}

// journalManifestWrapper adapts a *ChunkJournal to the manifest interface so a
// NomsBlockStore can hold the journal as its manifest separately from holding
// it as its tablePersister. The journal writer is closed and the latest root is
// flushed to the backing manifest through the tablePersister path
// (ChunkJournal.Close); this wrapper's Close releases the backing manifest,
// which holds the exclusive database file lock.
type journalManifestWrapper struct {
	journal *ChunkJournal
}

// Name implements manifest.
func (w journalManifestWrapper) Name() string {
	return w.journal.Name()
}

// ParseIfExists implements manifest.
func (w journalManifestWrapper) ParseIfExists(ctx context.Context, stats *Stats, readHook func() error) (bool, manifestContents, error) {
	return w.journal.ParseIfExists(ctx, stats, readHook)
}

// Update implements manifest.
func (w journalManifestWrapper) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	return w.journal.Update(ctx, behavior, lastLock, next, stats, writeHook)
}

func (w journalManifestWrapper) updateWithApplied(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, bool, error) {
	return w.journal.updateWithApplied(ctx, behavior, lastLock, next, stats, writeHook)
}

// UpdateGCGen implements manifest.
func (w journalManifestWrapper) UpdateGCGen(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, next manifestContents, stats *Stats, writeHook func() error) (manifestContents, error) {
	return w.journal.UpdateGCGen(ctx, behavior, lastLock, next, stats, writeHook)
}

// Close implements manifest. It releases the backing manifest, which holds the
// exclusive database file lock for a journaling store. Closing the journal
// writer and flushing the latest root happen in ChunkJournal.Close, via the
// tablePersister path.
func (w journalManifestWrapper) Close() error {
	return w.journal.backing.Close()
}

func (j *ChunkJournal) AccessMode() chunks.ExclusiveAccessMode {
	if j.backing.readOnly() {
		return chunks.ExclusiveAccessMode_ReadOnly
	}
	return chunks.ExclusiveAccessMode_Exclusive
}

func (j *ChunkJournal) Size() int64 {
	j.manifestMu.Lock()
	wr := j.wr
	j.manifestMu.Unlock()
	if wr != nil {
		return wr.size()
	}
	return 0
}

type journalConjoiner struct {
	child conjoinStrategy
}

func (c journalConjoiner) conjoinRequired(ts *tableSet) bool {
	return c.child.conjoinRequired(ts)
}

func (c journalConjoiner) chooseConjoinees(upstream []tableSpec, tables *tableSet) (conjoinees []tableSpec, err error) {
	pruned := make([]tableSpec, 0, len(upstream))
	for _, ts := range upstream {
		if !isJournalAddr(ts.name) {
			pruned = append(pruned, ts)
		}
	}
	return c.child.chooseConjoinees(pruned, tables)
}

func newJournalLock(dir string, timeout time.Duration, failOnTimeout bool) (*filelocks.Lock, chunks.ExclusiveAccessMode, error) {
	lock, err := filelocks.New(filepath.Join(dir, lockFileName))
	if err != nil {
		return nil, chunks.ExclusiveAccessMode_ReadOnly, err
	}
	// try to take the file lock. if we fail, make the manifest read-only.
	// if we succeed, hold the file lock until we close the journalManifest
	if timeout == 0 {
		err = lock.TryLock()
		if errors.Is(err, filelocks.ErrLocked) {
			err = filelocks.ErrTimeout
		}
	} else {
		err = lock.LockWithTimeout(timeout)
	}
	if errors.Is(err, filelocks.ErrTimeout) {
		// We didn't acquire the lock; close the *Lock instance and
		// either fail or fall back to read-only mode.
		_ = lock.Close()
		lock = nil
		if failOnTimeout {
			return nil, chunks.ExclusiveAccessMode_ReadOnly, ErrDatabaseLocked
		}
		return nil, chunks.ExclusiveAccessMode_ReadOnly, nil
	} else if err != nil {
		_ = lock.Close()
		return nil, chunks.ExclusiveAccessMode_ReadOnly, err
	}
	return lock, chunks.ExclusiveAccessMode_Exclusive, nil
}

// newJournalManifest makes a new file manifest.
// When failOnTimeout is true, callers want a hard error instead of falling back to read-only mode.
// (The behavior change is implemented separately; this is the plumbing flag.)
func newJournalManifest(ctx context.Context, dir string, lock *filelocks.Lock) (m *journalManifest, err error) {
	m = &journalManifest{dir: dir, lock: lock}

	var f *os.File
	f, err = openIfExists(filepath.Join(dir, manifestFileName))
	if err != nil {
		return nil, err
	} else if f == nil {
		return m, nil
	}
	defer func() {
		if cerr := f.Close(); err == nil {
			err = cerr // keep first error
		}
	}()

	var ok bool
	ok, _, err = m.ParseIfExists(ctx, &Stats{}, nil)
	if err != nil {
		return nil, err
	} else if !ok {
		err = ErrUnreadableManifest
		return nil, err
	}
	return
}

type journalManifest struct {
	lock *filelocks.Lock
	dir  string
}

func (jm *journalManifest) readOnly() bool {
	return jm.lock == nil
}

// Name implements manifest.
func (jm *journalManifest) Name() string {
	return jm.dir
}

// ParseIfExists implements manifest.
func (jm *journalManifest) ParseIfExists(ctx context.Context, stats *Stats, readHook func() error) (exists bool, contents manifestContents, err error) {
	t1 := time.Now()
	defer func() { stats.ReadManifestLatency.SampleTimeSince(t1) }()
	return parseIfExists(ctx, jm.dir, readHook)
}

// Update implements manifest.
func (jm *journalManifest) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (mc manifestContents, err error) {
	mc, _, err = jm.updateWithApplied(ctx, behavior, lastLock, newContents, stats, writeHook)
	return mc, err
}

func (jm *journalManifest) updateWithApplied(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (mc manifestContents, applied bool, err error) {
	if jm.readOnly() {
		_, mc, err = jm.ParseIfExists(ctx, stats, nil)
		if err != nil {
			return manifestContents{}, false, err
		}
		// return current contents and sentinel error
		return mc, false, errReadOnlyManifest
	}

	t1 := time.Now()
	defer func() { stats.WriteManifestLatency.SampleTimeSince(t1) }()
	checker := func(upstream, contents manifestContents) error {
		if contents.gcGen != upstream.gcGen {
			return chunks.ErrGCGenerationExpired
		}
		return nil
	}
	return updateWithCheckerApplied(ctx, behavior, jm.dir, checker, lastLock, newContents, writeHook)
}

// UpdateGCGen implements manifest.
func (jm *journalManifest) UpdateGCGen(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (mc manifestContents, err error) {
	if jm.readOnly() {
		_, mc, err = jm.ParseIfExists(ctx, stats, nil)
		if err != nil {
			return manifestContents{}, err
		}
		// return current contents and sentinel error
		return mc, errReadOnlyManifest
	}

	t1 := time.Now()
	defer func() { stats.WriteManifestLatency.SampleTimeSince(t1) }()
	return updateWithChecker(ctx, behavior, jm.dir, updateGCGenManifestCheck, lastLock, newContents, writeHook)
}

func updateGCGenManifestCheck(upstream, contents manifestContents) error {
	if upstream.unrecoverableV5Appendix && len(contents.appendix) == 0 && contents.lock == generateLockHash(contents.root, contents.specs, nil, nil) {
		return errors.New("cannot preserve unrecoverable V5 manifest appendix")
	}
	if contents.root != upstream.root {
		return errors.New("UpdateGCGen() cannot update the root. The attempt to do this is a bug in Dolt. Please report at https://github.com/dolthub/dolt/issues.")
	} else if contents.gcGen == upstream.gcGen {
		// Allow a no-op update.  These can happen
		// when we went through a GC cycle because the
		// store had novelty (novel upstreams,
		// memtables), but the end state was still the
		// same as what was in the manifest.
		return nil
	}
	return nil
}

func (jm *journalManifest) Close() (err error) {
	if jm.lock != nil {
		err = jm.lock.Unlock()
		if cerr := jm.lock.Close(); err == nil {
			err = cerr // keep first error
		}
		jm.lock = nil
	}
	return
}

func containsJournalSpec(specs []tableSpec) (ok bool) {
	for _, spec := range specs {
		if spec.name == journalAddr {
			ok = true
			break
		}
	}
	return
}
