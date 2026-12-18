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
//
// This file incorporates work covered by the following copyright and
// permission notice:
//
// Copyright 2016 Attic Labs, Inc. All rights reserved.
// Licensed under the Apache License, version 2.0:
// http://www.apache.org/licenses/LICENSE-2.0

package nbs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/nustiueudinastea/dolt/go/libraries/doltcore/dconfig"
	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/libraries/utils/file"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
	"github.com/nustiueudinastea/dolt/go/store/util/tempfiles"
)

var loadingTableFilesDisabled bool

func init() {
	if os.Getenv(dconfig.EnvAssertNoTableFilesRead) != "" {
		loadingTableFilesDisabled = true
	}
}

func PanicIfLoadingTableFilesDisabled() {
	if loadingTableFilesDisabled {
		panic("tried to load a table file or journal file but loading table files is disabled")
	}
}

const tempTablePrefix = "nbs_table_"

func newFSTablePersister(dir string, q MemoryQuotaProvider, mmapArchiveIndexes bool) tablePersister {
	return &fsTablePersister{
		q:                  q,
		protected:          make(map[hash.Hash]int32),
		activeTemps:        make(map[string]struct{}),
		dir:                dir,
		mmapArchiveIndexes: mmapArchiveIndexes,
	}
}

type fsTablePersister struct {
	q                  MemoryQuotaProvider
	dir                string
	mmapArchiveIndexes bool
	// protected is a ref-counted set of file hashes that must not be
	// pruned. Refs are added by Open (and clone/addRef) and by
	// file-landing methods (CopyTableFile, writeAndProtect, Exists). Refs
	// are removed by close/decRef and by closing the handle returned
	// from file-landing methods.
	protected map[hash.Hash]int32
	// activeTemps holds the basenames of in-flight temp table files created
	// by this persister while writeFn/Close run outside pruneMu. Protected
	// by mu.
	activeTemps map[string]struct{}
	// mu protects the protected and activeTemps maps from concurrent access.
	mu sync.Mutex
	// pruneMu serializes file operations with PruneTableFiles.
	// File-landing methods and Open take the read lock.
	// PruneTableFiles takes the write lock.
	pruneMu sync.RWMutex

	// test hook: called in ConjoinAll inside writeFn while pruneMu is not held.
	_testFtpConjoinWriteHook func(tempPath string)
	// test hook: called in ConjoinAll after Rename but before Open.
	_testFtpConjoinAfterRenameHook func()
}

func (ftp *fsTablePersister) addProtected(h hash.Hash) {
	ftp.mu.Lock()
	defer ftp.mu.Unlock()
	ftp.protected[h]++
}

func (ftp *fsTablePersister) removeProtected(h hash.Hash) {
	ftp.mu.Lock()
	defer ftp.mu.Unlock()
	if ftp.protected[h] <= 1 {
		delete(ftp.protected, h)
	} else {
		ftp.protected[h]--
	}
}

func (ftp *fsTablePersister) isProtected(h hash.Hash) bool {
	ftp.mu.Lock()
	defer ftp.mu.Unlock()
	return ftp.protected[h] > 0
}

func (ftp *fsTablePersister) addActiveTemp(base string) {
	ftp.mu.Lock()
	defer ftp.mu.Unlock()
	ftp.activeTemps[base] = struct{}{}
}

func (ftp *fsTablePersister) removeActiveTemp(base string) {
	ftp.mu.Lock()
	defer ftp.mu.Unlock()
	delete(ftp.activeTemps, base)
}

func (ftp *fsTablePersister) isActiveTemp(base string) bool {
	ftp.mu.Lock()
	defer ftp.mu.Unlock()
	_, ok := ftp.activeTemps[base]
	return ok
}

// pendingHandle is returned by file-landing methods. Closing it removes a
// ref from the protected set, allowing the file to be pruned once all refs
// are gone. Safe to double-close.
type pendingHandle struct {
	once sync.Once
	ftp  *fsTablePersister
	h    hash.Hash
}

func (ph *pendingHandle) Close() error {
	ph.once.Do(func() {
		ph.ftp.pruneMu.RLock()
		defer ph.ftp.pruneMu.RUnlock()
		ph.ftp.removeProtected(ph.h)
	})
	return nil
}

func (ftp *fsTablePersister) addPending(h hash.Hash) *pendingHandle {
	ftp.addProtected(h)
	return &pendingHandle{ftp: ftp, h: h}
}

var _ tablePersister = &fsTablePersister{}
var _ tableFilePersister = &fsTablePersister{}
var _ movingTableFilePersister = &fsTablePersister{}

type refCounter interface {
	decRef()
	addRef()
}

type noopRefCounter struct{}

func (noopRefCounter) decRef() {}
func (noopRefCounter) addRef() {}

type fsTablePersisterRefCounter struct {
	ftp  *fsTablePersister
	name hash.Hash
}

func (ftplc *fsTablePersisterRefCounter) decRef() {
	ftplc.ftp.pruneMu.RLock()
	defer ftplc.ftp.pruneMu.RUnlock()
	ftplc.ftp.removeProtected(ftplc.name)
}

func (ftplc *fsTablePersisterRefCounter) addRef() {
	ftplc.ftp.pruneMu.RLock()
	defer ftplc.ftp.pruneMu.RUnlock()
	ftplc.ftp.addProtected(ftplc.name)
}

func (ftp *fsTablePersister) Open(ctx context.Context, name hash.Hash, chunkCount uint32, opts openOpts, stats *Stats) (chunkSource, error) {
	PanicIfLoadingTableFilesDisabled()
	ftp.pruneMu.RLock()
	defer ftp.pruneMu.RUnlock()
	rc := fsTablePersisterRefCounter{ftp, name}
	cs, err := newFileTableReader(ctx, ftp.dir, name, chunkCount, ftp.q, ftp.mmapArchiveIndexes, &rc, opts, stats)
	if err != nil {
		return nil, err
	}
	ftp.addProtected(name)
	return cs, nil
}

// Exists reports whether a table file named |name| is already present, and if
// so returns a handle protecting it from pruning instead of writing it again.
//
// Currently, these handles are only effective for stores that do not
// experience multi-process concurrency. So this method must not be used on
// the backup or push path to a file:// store.
func (ftp *fsTablePersister) Exists(ctx context.Context, name string, chunkCount uint32, stats *Stats) (bool, io.Closer, error) {
	var ph *pendingHandle
	var foundName string

	err := func() error {
		ftp.pruneMu.RLock()
		defer ftp.pruneMu.RUnlock()

		if h, ok := hash.MaybeParse(name); ok {
			exists, err := tableFileExists(ctx, ftp.dir, h)
			if err != nil {
				return err
			}
			if exists {
				ph = ftp.addPending(h)
				foundName = h.String()
				return nil
			}
		}

		exists, err := archiveFileExists(ctx, ftp.dir, name)
		if err != nil {
			return err
		}
		if exists {
			h, ok := fileNameToAddr(name)
			if !ok {
				return fmt.Errorf("invalid file name: %s", name)
			}
			ph = ftp.addPending(h)
			foundName = h.String() + ArchiveFileSuffix
			return nil
		}
		return nil
	}()
	if err != nil || ph == nil {
		return false, nil, err
	}

	// Ensure both file contents and directory entry are durable before
	// returning an existing file for manifest publication (e.g. if a previous
	// write/move failed its directory sync).
	if err := syncExistingFileAndDir(ftp.dir, foundName); err != nil {
		_ = ph.Close()
		return false, nil, err
	}
	return true, ph, nil
}

func syncExistingFileAndDir(dir, name string) error {
	p := filepath.Join(dir, name)
	var (
		f   *os.File
		err error
	)
	if runtime.GOOS == "windows" {
		// FlushFileBuffers requires GENERIC_WRITE on Windows.
		f, err = os.OpenFile(p, os.O_RDWR, 0)
	} else {
		f, err = os.Open(p)
	}
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if err := errors.Join(syncErr, closeErr); err != nil {
		return err
	}
	return syncManifestDir(dir, "table_rename")
}

func (ftp *fsTablePersister) Persist(ctx context.Context, behavior dherrors.FatalBehavior, mt *memTable, haver chunkReader, keeper keeperF, stats *Stats) (chunkSource, gcBehavior, error) {
	t1 := time.Now()
	defer stats.PersistLatency.SampleTimeSince(t1)

	name, data, _, chunkCount, gcb, err := mt.write(haver, keeper, stats)
	if err != nil {
		return emptyChunkSource{}, gcBehavior_Continue, err
	}
	if gcb != gcBehavior_Continue {
		return emptyChunkSource{}, gcb, nil
	}

	src, err := ftp.persistTable(ctx, behavior, name, data, chunkCount, stats)
	if err != nil {
		return emptyChunkSource{}, gcBehavior_Continue, err
	}
	return src, gcBehavior_Continue, nil
}

func (ftp *fsTablePersister) Path() string {
	return ftp.dir
}

func (ftp *fsTablePersister) CopyTableFile(_ context.Context, r io.Reader, fileId string, _ uint64, _ uint64) (io.Closer, error) {
	return ftp.writeAndProtect(fileId, func(temp *os.File) error {
		if _, err := io.Copy(temp, r); err != nil {
			return err
		}
		return temp.Sync()
	})
}

func (ftp *fsTablePersister) TryMoveCmpChunkTableWriter(ctx context.Context, filename string, w GenericTableWriter) (io.Closer, error) {
	addr, ok := fileNameToAddr(filename)
	if !ok {
		return nil, fmt.Errorf("invalid filename for TryMoveCmpChunkTableWriter: %s", filename)
	}
	if isJournalAddr(addr) {
		return nil, fmt.Errorf("cannot write table file to reserved chunk journal name %s", filename)
	}

	ftp.pruneMu.RLock()
	if err := w.FlushToFile(filepath.Join(ftp.dir, filename)); err != nil {
		ftp.pruneMu.RUnlock()
		return nil, err
	}
	ph := ftp.addPending(addr)
	ftp.pruneMu.RUnlock()

	if err := syncManifestDir(ftp.dir, "table_rename"); err != nil {
		_ = ph.Close()
		return nil, err
	}
	return ph, nil
}

// writeAndProtect creates a temp file in ftp.dir, calls writeFn to populate it,
// renames it to its final name, and adds it to the pending set. The returned
// handle must be closed after the file has been Open'd or is no longer needed.
//
// Temp file creation+registration and final rename+protection each run under
// ftp.pruneMu.RLock(), while writeFn and temp.Close run without holding
// ftp.pruneMu so concurrent PruneTableFiles calls do not stall behind bulk
// table copy/sync I/O. While outside pruneMu, the temp file's basename stays
// registered in ftp.activeTemps so local prune paths on this persister skip it.
//
// A file that already exists under the final name is never replaced: it may be
// live, open and mmapped, and its replacement is not known to open. Instead the
// temp file is discarded and the existing file is touched, so that it reads as
// freshly landed to pruneUnreferencedWithGrace.
//
// If writeFn fails, panics, or the temp file cannot be closed or renamed, the
// inflight temp file is removed and unregistered on every exit path.
func (ftp *fsTablePersister) writeAndProtect(finalName string, writeFn func(temp *os.File) error) (*pendingHandle, error) {
	addr, ok := fileNameToAddr(finalName)
	if !ok {
		return nil, fmt.Errorf("invalid filename: %s", finalName)
	}
	if isJournalAddr(addr) {
		return nil, fmt.Errorf("cannot write table file to reserved chunk journal name %s", finalName)
	}

	ftp.pruneMu.RLock()
	temp, err := tempfiles.MovableTempFileProvider.NewFile(ftp.dir, tempTablePrefix)
	if err != nil {
		ftp.pruneMu.RUnlock()
		return nil, err
	}
	tempName := temp.Name()
	tempBase := filepath.Base(tempName)
	ftp.addActiveTemp(tempBase)
	ftp.pruneMu.RUnlock()

	tempActive := true
	tempClosed := false
	defer func() {
		if !tempActive {
			return
		}
		if !tempClosed {
			_ = temp.Close()
		}
		_ = file.Remove(tempName)
		ftp.removeActiveTemp(tempBase)
	}()

	if err = writeFn(temp); err != nil {
		return nil, err
	}
	tempClosed = true
	if err = temp.Close(); err != nil {
		return nil, err
	}
	ftp.pruneMu.RLock()
	finalPath := filepath.Join(ftp.dir, finalName)
	if err = file.RenameNoReplace(tempName, finalPath); err != nil {
		_ = file.Remove(tempName)
		if !errors.Is(err, fs.ErrExist) {
			ftp.removeActiveTemp(tempBase)
			tempActive = false
			ftp.pruneMu.RUnlock()
			return nil, err
		}
		// pruneMu keeps the existing file from being pruned out from
		// under us until it is protected below.
		if err = file.Touch(finalPath); err != nil {
			ftp.removeActiveTemp(tempBase)
			tempActive = false
			ftp.pruneMu.RUnlock()
			return nil, err
		}
	}
	ph := ftp.addPending(addr)
	ftp.removeActiveTemp(tempBase)
	tempActive = false
	ftp.pruneMu.RUnlock()

	// Persist the renamed table file's directory entry before any manifest
	// update can publish a dependency on |addr|.
	if err = syncManifestDir(ftp.dir, "table_rename"); err != nil {
		_ = ph.Close()
		return nil, err
	}
	return ph, nil
}

func (ftp *fsTablePersister) persistTable(ctx context.Context, behavior dherrors.FatalBehavior, name hash.Hash, data []byte, chunkCount uint32, stats *Stats) (cs chunkSource, err error) {
	if chunkCount == 0 {
		return emptyChunkSource{}, nil
	}

	ph, err := ftp.writeAndProtect(name.String(), func(temp *os.File) error {
		if _, err := io.Copy(temp, bytes.NewReader(data)); err != nil {
			return err
		}
		return temp.Sync()
	})
	if err != nil {
		return nil, err
	}
	defer ph.Close()

	// Run the more expensive deepValidate validation on the newly
	// written table file. We're about to take a dependency on it.
	return ftp.Open(ctx, name, chunkCount, openOpts{deepValidate: true}, stats)
}

func (ftp *fsTablePersister) ConjoinAll(ctx context.Context, behavior dherrors.FatalBehavior, sources chunkSources, stats *Stats) (chunkSource, cleanupFunc, error) {
	plan, err := planRangeCopyConjoin(ctx, sources, ftp.q, stats)
	if err != nil {
		return emptyChunkSource{}, nil, err
	}
	defer plan.closer()

	if plan.chunkCount == 0 {
		return emptyChunkSource{}, func() {}, nil
	}

	ph, err := ftp.writeAndProtect(plan.name.String()+plan.suffix, func(temp *os.File) error {
		if ftp._testFtpConjoinWriteHook != nil {
			ftp._testFtpConjoinWriteHook(temp.Name())
		}
		for _, sws := range plan.sources.sws {
			r, _, err := sws.source.reader(ctx, behavior)
			if err != nil {
				return err
			}

			n, err := io.CopyN(temp, r, int64(sws.dataLen))
			if err != nil {
				r.Close()
				return err
			}

			if uint64(n) != sws.dataLen {
				r.Close()
				return errors.New("failed to copy all data")
			}

			if err := r.Close(); err != nil {
				return err
			}
		}

		if _, err := temp.Write(plan.mergedIndex); err != nil {
			return err
		}
		return temp.Sync()
	})
	if err != nil {
		return nil, nil, err
	}
	if ftp._testFtpConjoinAfterRenameHook != nil {
		ftp._testFtpConjoinAfterRenameHook()
	}
	defer ph.Close()

	cs, err := ftp.Open(ctx, plan.name, plan.chunkCount, openOpts{deepValidate: true}, stats)
	if err != nil {
		return nil, nil, err
	}
	return cs, func() {
		ftp.pruneMu.Lock()
		defer ftp.pruneMu.Unlock()
		for _, s := range sources {
			h := s.hash()
			if ftp.protected[h] > 0 {
				continue
			}
			file.Remove(filepath.Join(ftp.dir, h.String()+s.suffix()))
		}
	}, nil
}

// pruneUnreferencedWithGrace reclaims table files in ftp.dir that neither the
// destination's manifest nor this process reference, subject to the
// directory-wide quiescence check in pruneDirWithGrace. |lock| supplies the
// manifest's contribution to the keep set. ftp adds its own |protected| set to
// the set of things to keep and skips any temp file active on this persister.
func (ftp *fsTablePersister) pruneUnreferencedWithGrace(ctx context.Context, grace time.Duration, lock lockKeepers) (PruneStats, error) {
	ftp.pruneMu.Lock()
	defer ftp.pruneMu.Unlock()

	lockAndProtect := func(ctx context.Context) (hash.HashSet, func() error, error) {
		keep, release, err := lock(ctx)
		if err != nil {
			return nil, nil, err
		}
		ftp.mu.Lock()
		for h, n := range ftp.protected {
			if n > 0 {
				keep.Insert(h)
			}
		}
		ftp.mu.Unlock()
		return keep, release, nil
	}
	return pruneDirWithGraceAndTemps(ctx, ftp.dir, grace, lockAndProtect, ftp.isActiveTemp)
}

func (ftp *fsTablePersister) PruneTableFiles(ctx context.Context) error {
	return ftp.pruneWithKeepers(ctx, nil, nil)
}

// pruneWithKeepers executes a local prune pass under ftp.pruneMu.Lock().
// When |lock| is non-nil, it runs under ftp.pruneMu.Lock() to acquire the
// manifest or journal serialization lock and collect the authoritative keep
// set, and syncManifestDir(ftp.dir) must succeed while that lock is held
// before any candidate file is unlinked.
//
// When |onlyCandidates| is non-nil, only those basenames are considered for
// table-file removal (used by conjoin source cleanup); otherwise ftp.dir is
// scanned for unreferenced table files and inactive temp files.
func (ftp *fsTablePersister) pruneWithKeepers(ctx context.Context, onlyCandidates []string, lock lockKeepers) (err error) {
	ftp.pruneMu.Lock()
	defer ftp.pruneMu.Unlock()

	var keep hash.HashSet
	if lock != nil {
		var release func() error
		keep, release, err = lock(ctx)
		if err != nil {
			return err
		}
		defer func() {
			if rerr := release(); rerr != nil {
				err = errors.Join(err, rerr)
			}
		}()
	}

	parseTableFileHash := func(name string) (hash.Hash, bool) {
		name = strings.TrimSuffix(name, ArchiveFileSuffix)
		if len(name) != 32 {
			return hash.Hash{}, false
		}
		return hash.MaybeParse(name)
	}

	var toDelete []string
	if onlyCandidates != nil {
		for _, name := range onlyCandidates {
			if name == chunkJournalName || strings.HasPrefix(name, tempTablePrefix) {
				continue
			}
			h, ok := parseTableFileHash(name)
			if !ok {
				continue
			}
			if ftp.isProtected(h) || (keep != nil && keep.Has(h)) {
				continue
			}
			toDelete = append(toDelete, path.Join(ftp.dir, name))
		}
	} else {
		fileInfos, rerr := os.ReadDir(ftp.dir)
		if rerr != nil {
			return rerr
		}
		for _, info := range fileInfos {
			if info.IsDir() {
				continue
			}
			name := info.Name()
			if name == chunkJournalName {
				continue
			}
			filePath := path.Join(ftp.dir, name)
			if strings.HasPrefix(name, tempTablePrefix) {
				if ftp.isActiveTemp(name) {
					continue
				}
				toDelete = append(toDelete, filePath)
				continue
			}
			h, ok := parseTableFileHash(name)
			if !ok {
				continue
			}
			if ftp.isProtected(h) || (keep != nil && keep.Has(h)) {
				continue
			}
			toDelete = append(toDelete, filePath)
		}
	}

	if len(toDelete) == 0 {
		return nil
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if lock != nil {
		if syncErr := syncManifestDir(ftp.dir, "prune"); syncErr != nil {
			return fmt.Errorf("error syncing manifest directory %s before prune: %w", ftp.dir, syncErr)
		}
	}

	var errs []error
	for _, filePath := range toDelete {
		if err := file.Remove(filePath); err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, fmt.Errorf("error removing file %s: %w", filePath, err))
		}
	}

	return errors.Join(errs...)
}

func (ftp *fsTablePersister) Close() error {
	return nil
}

func (ftp *fsTablePersister) Teardown(ctx context.Context) error {
	return nil
}

func (ftp *fsTablePersister) AccessMode() chunks.ExclusiveAccessMode {
	return chunks.ExclusiveAccessMode_Shared
}
