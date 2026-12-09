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
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	filelocks "github.com/nustiueudinastea/dolt/go/libraries/utils/filelocks"

	dherrors "github.com/nustiueudinastea/dolt/go/libraries/utils/errors"
	"github.com/nustiueudinastea/dolt/go/libraries/utils/file"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
	"github.com/nustiueudinastea/dolt/go/store/util/tempfiles"
)

const (
	manifestFileName = "manifest"
	lockFileName     = "LOCK"
	lockFileTimeout  = time.Millisecond * 100

	// tempManifestPrefix names the temp file a manifest update is written to
	// before being renamed over manifestFileName.
	tempManifestPrefix = "nbs_manifest_"

	storageVersion4 = "4"

	prefixLen = 5
)

var ErrUnreadableManifest = errors.New("could not read file manifest")

var ErrDirSyncUnsupported = errors.New("directory sync unavailable on windows: refusing destructive prune")

// _testSyncManifestDir overrides file.SyncDirectoryHandle in tests.
// |reason| distinguishes "table_rename", "manifest_rename", and "prune".
var _testSyncManifestDir atomic.Pointer[func(dir, reason string) error]

// _testFileManifestUnlockHook injects post-publication unlock failures in tests.
var _testFileManifestUnlockHook atomic.Pointer[func(dir string) error]

func checkPruneDirSyncSupported() error {
	if fn := _testSyncManifestDir.Load(); fn != nil && *fn != nil {
		return nil
	}
	if runtime.GOOS == "windows" {
		return ErrDirSyncUnsupported
	}
	return nil
}

// syncManifestDir fsyncs the directory entry metadata on POSIX filesystems.
// On Windows, Dolt's file.SyncDirectoryHandle is a no-op, so destructive
// prune fails closed with ErrDirSyncUnsupported rather than unlinking
// superseded table files without a directory durability barrier.
func syncManifestDir(dir, reason string) error {
	if fn := _testSyncManifestDir.Load(); fn != nil && *fn != nil {
		return (*fn)(dir, reason)
	}
	if runtime.GOOS == "windows" && reason == "prune" {
		return ErrDirSyncUnsupported
	}
	return file.SyncDirectoryHandle(dir)
}

// manifestDirSyncError records that a manifest file rename succeeded, but the
// subsequent directory fsync failed. Because crash survival of the rename is
// uncertain until directory sync succeeds, callers must retain both |prev| and
// |next| table sets and reconcile before resuming destructive maintenance.
type manifestDirSyncError struct {
	dir  string
	prev manifestContents
	next manifestContents
	err  error
}

func (e *manifestDirSyncError) Error() string { return e.err.Error() }
func (e *manifestDirSyncError) Unwrap() error { return e.err }

// manifestPostPublishError wraps an error (such as lock release failure)
// encountered after a new manifest was already renamed and synced to disk.
type manifestPostPublishError struct {
	next manifestContents
	err  error
}

func (e *manifestPostPublishError) Error() string { return e.err.Error() }
func (e *manifestPostPublishError) Unwrap() error { return e.err }

type manifestChecker func(upstream, contents manifestContents) error

// ParseManifest parses a manifest file from the supplied reader
func ParseManifest(r io.Reader) (ManifestInfo, error) {
	return parseManifest(r)
}

func MaybeMigrateFileManifest(ctx context.Context, dir string) (bool, error) {
	_, err := os.Stat(filepath.Join(dir, manifestFileName))
	if os.IsNotExist(err) {
		// no manifest exists, no need to migrate
		return false, nil
	} else if err != nil {
		return false, err
	}

	_, contents, err := parseIfExists(ctx, dir, nil)
	if err != nil {
		return false, err
	}

	if contents.manifestVers == StorageVersion {
		// already on v5, no need to migrate
		return false, nil
	}

	check := func(_, contents manifestContents) error {
		if !contents.gcGen.IsEmpty() {
			return errors.New("migrating from v4 to v5 should result in a manifest with a 0 gcGen")
		}

		return nil
	}

	_, err = updateWithChecker(ctx, dherrors.FatalBehaviorError, dir, check, contents.lock, contents, nil)

	if err != nil {
		return false, err
	}

	return true, err
}

// getFileManifest makes a new file manifest.
func getFileManifest(ctx context.Context, dir string) (m manifest, err error) {
	lock, err := filelocks.New(filepath.Join(dir, lockFileName))
	if err != nil {
		return nil, err
	}
	// If we don't return the manifest, which owns the lock, release it here.
	defer func() {
		if err != nil {
			_ = lock.Close()
		}
	}()
	m = fileManifest{dir: dir, lock: lock, lockMu: new(sync.Mutex)}

	f, err := openIfExists(filepath.Join(dir, manifestFileName))
	if err != nil {
		return nil, err
	} else if f == nil {
		return m, nil
	}
	defer func() {
		// keep first error
		if cerr := f.Close(); err == nil {
			err = cerr
		}
	}()

	ok, _, err := m.ParseIfExists(ctx, &Stats{}, nil)
	if err != nil {
		return nil, err
	} else if !ok {
		return nil, ErrUnreadableManifest
	}
	return
}

type fileManifest struct {
	// lockMu serializes in-process acquisition of |lock| across Update,
	// UpdateGCGen, LockManifest, and Close. filelocks.Lock returns an
	// immediate error if locked twice concurrently on the same handle.
	lockMu *sync.Mutex
	// lock is the dir/LOCK flock. It is a writer-exclusion lock.
	// Update, UpdateGCGen and LockManifest take it.
	lock *filelocks.Lock
	dir  string
}

func (fm fileManifest) acquireLock() (func() error, error) {
	if fm.lockMu != nil {
		fm.lockMu.Lock()
	}
	if err := tryFileLock(fm.lock); err != nil {
		if fm.lockMu != nil {
			fm.lockMu.Unlock()
		}
		return nil, err
	}
	var once sync.Once
	return func() error {
		var uerr error
		once.Do(func() {
			uerr = fm.lock.Unlock()
			if fm.lockMu != nil {
				fm.lockMu.Unlock()
			}
			if uerr == nil {
				if fn := _testFileManifestUnlockHook.Load(); fn != nil && *fn != nil {
					uerr = (*fn)(fm.dir)
				}
			}
		})
		return uerr
	}, nil
}

func (fm fileManifest) Close() error {
	if fm.lockMu != nil {
		fm.lockMu.Lock()
		defer fm.lockMu.Unlock()
	}
	return fm.lock.Close()
}

// Returns nil if path does not exist
func openIfExists(path string) (*os.File, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return f, err
}

func (fm fileManifest) Name() string {
	return fm.dir
}

// ParseIfExists parses the manifest file in fm.dir and returns its contents,
// setting |exists| to true. If there is no manifest file, it sets |exists| to
// false and returns; the other return values are then undefined.
//
// Parsing the manifest does not interact with fm.lock. Returned manifest
// contents are guaranteed to be a consistent view of something that was
// written as a manifest, but they may no longer be current even as this
// method returns.
//
// |readHook|, if non-nil, is executed before the manifest is opened, to allow
// for race condition testing.
func (fm fileManifest) ParseIfExists(
	ctx context.Context,
	stats *Stats,
	readHook func() error,
) (exists bool, contents manifestContents, err error) {
	t1 := time.Now()
	defer func() { stats.ReadManifestLatency.SampleTimeSince(t1) }()

	return parseIfExists(ctx, fm.dir, readHook)
}

// manifestAppliedUpdater is an optional manifest capability that distinguishes
// a stale-lock return (applied == false) from a newly committed update even
// when the existing manifest's lock hash matches the proposed lock hash.
type manifestAppliedUpdater interface {
	updateWithApplied(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (mc manifestContents, applied bool, err error)
}

func (fm fileManifest) Update(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (mc manifestContents, err error) {
	mc, _, err = fm.updateWithApplied(ctx, behavior, lastLock, newContents, stats, writeHook)
	return mc, err
}

func (fm fileManifest) updateWithApplied(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (mc manifestContents, applied bool, err error) {
	t1 := time.Now()
	defer func() { stats.WriteManifestLatency.SampleTimeSince(t1) }()

	// hold the file lock while we update
	unlock, err := fm.acquireLock()
	if err != nil {
		return manifestContents{}, false, err
	}
	defer func() {
		if cerr := unlock(); err == nil && cerr != nil {
			if applied {
				err = &manifestPostPublishError{next: mc, err: cerr}
			} else {
				err = cerr
			}
		}
	}()

	checker := func(upstream, contents manifestContents) error {
		if contents.gcGen != upstream.gcGen {
			return chunks.ErrGCGenerationExpired
		}
		return checkNewSpecsPresent(fm.dir, upstream, contents)
	}

	return updateWithCheckerApplied(ctx, behavior, fm.dir, checker, lastLock, newContents, writeHook)
}

func (fm fileManifest) UpdateGCGen(ctx context.Context, behavior dherrors.FatalBehavior, lastLock hash.Hash, newContents manifestContents, stats *Stats, writeHook func() error) (mc manifestContents, err error) {
	t1 := time.Now()
	defer func() { stats.WriteManifestLatency.SampleTimeSince(t1) }()

	// hold the file lock while we update
	unlock, err := fm.acquireLock()
	if err != nil {
		return manifestContents{}, err
	}
	var applied bool
	defer func() {
		if cerr := unlock(); err == nil && cerr != nil {
			if applied {
				err = &manifestPostPublishError{next: mc, err: cerr}
			} else {
				err = cerr
			}
		}
	}()

	checker := func(upstream, contents manifestContents) error {
		if err := updateGCGenManifestCheck(upstream, contents); err != nil {
			return err
		}
		return checkNewSpecsPresent(fm.dir, upstream, contents)
	}

	mc, applied, err = updateWithCheckerApplied(ctx, behavior, fm.dir, checker, lastLock, newContents, writeHook)
	return mc, err
}

var _ manifestLocker = fileManifest{}

// LockManifest implements [manifestLocker]. It takes the same file lock Update
// takes, so a manifest update by any process that respects the lock cannot be
// published until the caller releases.
func (fm fileManifest) LockManifest(ctx context.Context) (lockedManifest, error) {
	unlock, err := fm.acquireLock()
	if err != nil {
		return lockedManifest{}, err
	}

	exists, contents, err := parseIfExists(ctx, fm.dir, nil)
	if err != nil {
		if uerr := unlock(); uerr != nil {
			err = errors.Join(err, uerr)
		}
		return lockedManifest{}, err
	}
	return lockedManifest{exists: exists, contents: contents, unlock: unlock}, nil
}

// ErrManifestSpecMissingTableFile is returned by a manifest update that would
// have published a dependency on a table file that is not in the directory.
var ErrManifestSpecMissingTableFile = errors.New("refusing to write a manifest referencing a table file that is not present")

// checkNewSpecsPresent verifies that every table file |contents| newly depends
// on is present in |dir|. Callers hold the manifest file lock, and this runs
// after the on-disk manifest has been read and before the new one is renamed
// into place, so a file that passes here cannot be removed by a lock-respecting
// process before the manifest naming it is committed.
//
// Only specs |upstream| does not already carry are checked. If |upstream| is
// stale, we need to rebase regardless, and this manifest update is doomed. When
// it is not stale, only the new specs need to be asserted as still present.
func checkNewSpecsPresent(dir string, upstream, contents manifestContents) error {
	existing := upstream.getSpecSet()
	for h := range upstream.getAppendixSet() {
		existing[h] = struct{}{}
	}

	var missing []string
	checked := make(map[hash.Hash]struct{})
	for _, specs := range [][]tableSpec{contents.specs, contents.appendix} {
		for _, s := range specs {
			if _, ok := existing[s.name]; ok {
				continue
			}
			if _, ok := checked[s.name]; ok {
				continue
			}
			checked[s.name] = struct{}{}

			ok, err := tableFileOrArchiveExists(dir, s.name)
			if err != nil {
				return err
			}
			if !ok {
				missing = append(missing, s.name.String())
			}
		}
	}

	if len(missing) > 0 {
		return fmt.Errorf("%w: %s in %s", ErrManifestSpecMissingTableFile, strings.Join(missing, ", "), dir)
	}
	return nil
}

// tableFileOrArchiveExists reports whether |h| is present in |dir| as either a
// table file or an archive. A tableSpec records only the address, so which of
// the two it is has to be discovered by looking.
func tableFileOrArchiveExists(dir string, h hash.Hash) (bool, error) {
	for _, name := range []string{h.String(), h.String() + ArchiveFileSuffix} {
		_, err := os.Stat(filepath.Join(dir, name))
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return false, err
		}
	}
	return false, nil
}

// parseV5Manifest parses the v5 manifest from the Reader given. Assumes the first field (the manifest version and
// following : character) have already been consumed by the reader.
//
// |-- String --|-- String --|-------- String --------|-------- String --------|-------- String -----------------|
// | nbs version:Noms version:Base32-encoded lock hash:Base32-encoded root hash:Base32-encoded GC generation hash
//
// |-- String --|- String --|...|-- String --|- String --|
// :table 1 hash:table 1 cnt:...:table N hash:table N cnt|
func parseV5Manifest(r io.Reader) (manifestContents, error) {
	manifest, err := io.ReadAll(r)

	if err != nil {
		return manifestContents{}, err
	}

	slices := strings.Split(string(manifest), ":")
	if len(slices) < prefixLen-1 || len(slices)%2 != 0 {
		return manifestContents{}, ErrCorruptManifest
	}

	specs, err := parseSpecs(slices[prefixLen-1:])
	if err != nil {
		return manifestContents{}, err
	}

	lock, ok := hash.MaybeParse(slices[1])
	if !ok {
		return manifestContents{}, fmt.Errorf("%w: could not parse lock hash: %s", ErrCorruptManifest, slices[1])
	}

	root, ok := hash.MaybeParse(slices[2])
	if !ok {
		return manifestContents{}, fmt.Errorf("%w: could not parse root hash: %s", ErrCorruptManifest, slices[2])
	}

	gcGen, ok := hash.MaybeParse(slices[3])
	if !ok {
		return manifestContents{}, fmt.Errorf("%w: could not parse GC generation hash: %s", ErrCorruptManifest, slices[3])
	}

	mc := manifestContents{
		manifestVers: StorageVersion,
		nbfVers:      slices[0],
		lock:         lock,
		root:         root,
		gcGen:        gcGen,
		specs:        specs,
	}
	if recovered, ok := recoverV5Appendix(mc); ok {
		mc.appendix = recovered
	} else if len(mc.specs) > 0 && !mc.lock.IsEmpty() && generateLockHash(mc.root, mc.specs, nil, nil) != mc.lock {
		mc.unrecoverableV5Appendix = true
	}
	return mc, nil
}

// parseManifest parses the manifest bytes in the reader given and returns the contents. Consumes the first few bytes
func parseManifest(r io.Reader) (manifestContents, error) {
	var version []byte
	buf := make([]byte, 1)

	// Parse the manifest up to the : character
	chars := 0
	for ; chars < 8; chars++ {
		_, err := r.Read(buf)
		if err != nil {
			return manifestContents{}, err
		}
		if buf[0] == ':' {
			break
		}
		version = append(version, buf[0])
	}
	if chars >= 8 {
		return manifestContents{}, ErrCorruptManifest
	}

	switch string(version) {
	case storageVersion4:
		return parseV4Manifest(r)
	case StorageVersion:
		return parseV5Manifest(r)
	default:
		return manifestContents{}, fmt.Errorf("Unknown manifest version: %s. You may need to update your client", string(version))
	}
}

func writeManifest(temp io.Writer, contents manifestContents) error {
	if len(contents.nbfVers) == 0 {
		return errors.New("runtime error: Noms format version cannot be empty")
	}
	if contents.lock.IsEmpty() {
		return errors.New("runtime error: Lock hash cannot be empty")
	}

	strs := make([]string, 2*len(contents.specs)+prefixLen)
	strs[0], strs[1], strs[2], strs[3], strs[4] = StorageVersion, contents.nbfVers, contents.lock.String(), contents.root.String(), contents.gcGen.String()
	tableInfo := strs[prefixLen:]
	formatSpecs(contents.specs, tableInfo)
	_, err := io.WriteString(temp, strings.Join(strs, ":"))

	return err
}

// parseV4Manifest parses the v4 manifest from the Reader given. Assumes the first field (the manifest version and
// following : character) have already been consumed by the reader.
//
// |-- String --|-- String --|-------- String --------|-------- String --------|-- String --|- String --|...|-- String --|- String --|
// | nbs version:Noms version:Base32-encoded lock hash:Base32-encoded root hash:table 1 hash:table 1 cnt:...:table N hash:table N cnt|
func parseV4Manifest(r io.Reader) (manifestContents, error) {
	manifest, err := io.ReadAll(r)

	if err != nil {
		return manifestContents{}, err
	}

	slices := strings.Split(string(manifest), ":")
	if len(slices) < 3 || len(slices)%2 == 0 {
		return manifestContents{}, ErrCorruptManifest
	}

	specs, err := parseSpecs(slices[3:])

	if err != nil {
		return manifestContents{}, err
	}

	ad, ok := hash.MaybeParse(slices[1])
	if !ok {
		return manifestContents{}, fmt.Errorf("%w: could not parse lock hash: %s", ErrCorruptManifest, slices[1])
	}

	root, ok := hash.MaybeParse(slices[2])
	if !ok {
		return manifestContents{}, fmt.Errorf("%w: could not parse root hash: %s", ErrCorruptManifest, slices[2])
	}

	return manifestContents{
		manifestVers: storageVersion4,
		nbfVers:      slices[0],
		lock:         ad,
		root:         root,
		specs:        specs,
	}, nil
}

// parseIfExists parses the manifest file in |dir| if it exists.
func parseIfExists(_ context.Context, dir string, readHook func() error) (exists bool, contents manifestContents, err error) {
	if readHook != nil {
		if err = readHook(); err != nil {
			return false, manifestContents{}, err
		}
	}

	var f *os.File
	if f, err = openIfExists(filepath.Join(dir, manifestFileName)); err != nil {
		return false, manifestContents{}, err
	} else if f == nil {
		return false, manifestContents{}, nil
	}
	defer func() {
		if cerr := f.Close(); err == nil {
			err = cerr // keep first error
		}
	}()

	contents, err = parseManifest(f)
	if err != nil {
		return false, contents, err
	}
	exists = true
	return
}

// updateWithChecker updates the manifest if |validate| is satisfied. Callers
// must have exclusive write access to |dir|'s manifest, by whichever means
// they arrange it: fileManifest takes dir/LOCK for the call, journalManifest
// holds the exclusive database lock for its whole lifetime, and
// MaybeMigrateFileManifest takes nothing, relying on running before the store
// is open.
func updateWithChecker(ctx context.Context, behavior dherrors.FatalBehavior, dir string, validate manifestChecker, lastLock hash.Hash, newContents manifestContents, writeHook func() error) (mc manifestContents, err error) {
	mc, _, err = updateWithCheckerApplied(ctx, behavior, dir, validate, lastLock, newContents, writeHook)
	return mc, err
}

func updateWithCheckerApplied(_ context.Context, behavior dherrors.FatalBehavior, dir string, validate manifestChecker, lastLock hash.Hash, newContents manifestContents, writeHook func() error) (mc manifestContents, applied bool, err error) {
	var tempManifestPath string

	// Write a temporary manifest file, to be renamed over manifestFileName upon success.
	// The closure here ensures this file is closed before moving on.
	tempManifestPath, err = func() (name string, ferr error) {
		var temp *os.File
		temp, ferr = tempfiles.MovableTempFileProvider.NewFile(dir, tempManifestPrefix)
		if ferr != nil {
			return "", ferr
		}

		defer func() {
			closeErr := temp.Close()
			if ferr == nil {
				ferr = closeErr
			}
		}()

		ferr = writeManifest(temp, newContents)
		if ferr != nil {
			return "", ferr
		}

		if ferr = temp.Sync(); ferr != nil {
			return "", ferr
		}

		return temp.Name(), nil
	}()

	if err != nil {
		return manifestContents{}, false, err
	}

	defer file.Remove(tempManifestPath) // If we rename below, this will be a no-op

	// writeHook is for testing, allowing other code to slip in and try to do stuff while we hold the lock.
	if writeHook != nil {
		err = writeHook()

		if err != nil {
			return manifestContents{}, false, err
		}
	}

	var upstream manifestContents
	// Read current manifest (if it exists). The closure ensures that the file is closed before moving on, so we can rename over it later if need be.
	manifestPath := filepath.Join(dir, manifestFileName)
	upstream, err = func() (upstream manifestContents, ferr error) {
		if f, ferr := openIfExists(manifestPath); ferr == nil && f != nil {
			defer func() {
				closeErr := f.Close()

				if ferr == nil {
					ferr = closeErr
				}
			}()

			upstream, ferr = parseManifest(f)

			if ferr != nil {
				return manifestContents{}, ferr
			}

			if newContents.nbfVers != upstream.nbfVers {
				return manifestContents{}, errors.New("Update cannot change manifest version")
			}

			return upstream, nil
		} else if ferr != nil {
			return manifestContents{}, ferr
		}

		if !lastLock.IsEmpty() {
			return manifestContents{}, errors.New("new manifest created with non 0 lock")
		}

		return manifestContents{}, nil
	}()

	if err != nil {
		return manifestContents{}, false, err
	}

	if lastLock != upstream.lock {
		return upstream, false, nil
	}

	// this is where we assert that gcGen is correct
	err = validate(upstream, newContents)

	if err != nil {
		return manifestContents{}, false, err
	}

	err = file.Rename(tempManifestPath, manifestPath)
	if err != nil {
		// Errors up until this point are fallible, because the manifest itself hasn't been
		// committed. An error here or later, however, means the directory could be in an unknown
		// state. So these are treated as fatal errors.
		return manifestContents{}, false, dherrors.Fatalf(behavior, "%w: error renaming file store manifest", err)
	}

	if err = syncManifestDir(dir, "manifest_rename"); err != nil {
		ferr := dherrors.Fatalf(behavior, "%w: error fsyncing directory after manifest file rename", err)
		return manifestContents{}, false, &manifestDirSyncError{
			dir:  dir,
			prev: upstream,
			next: newContents,
			err:  ferr,
		}
	}

	return newContents, true, nil
}

func tryFileLock(lock *filelocks.Lock) (err error) {
	err = lock.LockWithTimeout(lockFileTimeout)
	if errors.Is(err, filelocks.ErrTimeout) {
		err = fmt.Errorf("timed out reading database manifest: %w", err)
	}
	return
}
