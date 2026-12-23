// Copyright 2024 Dolthub, Inc.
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
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/sirupsen/logrus"

	"github.com/nustiueudinastea/dolt/go/libraries/utils/file"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/constants"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

type GhostBlockStore struct {
	// skippedRefs is never modified once it is stored here, only replaced, so
	// that readers need no lock. Anything which looks at it more than once
	// should do so through a single call to |snapshot|.
	skippedRefs      atomic.Pointer[hash.HashSet]
	ghostObjectsFile string
	// persistMu keeps the file and |skippedRefs| in agreement.
	persistMu sync.Mutex

	// Test-only hooks, called with the temporary file before anything is
	// written to it, and with its path before it replaces the previous file.
	_testBeforeWriteHook  func(temp *os.File)
	_testBeforeRenameHook func(tempPath string)
}

// We use the Has, HasMany, Get, GetMany, GetManyCompressed, and PersistGhostHashes methods from the ChunkStore interface. All other methods are not supported.
var _ chunks.ChunkStore = (*GhostBlockStore)(nil)
var _ NBSCompressedChunkStore = (*GenerationalNBS)(nil)

// NewGhostBlockStore returns a new GhostBlockStore instance. Currently the only parameter is the path to the directory
// where we will create a text file called ghostObjects.txt. This file will contain the hashes of the ghost objects. Creation
// and use of this file is constrained to this instance. If there is no ghostObjects.txt file, then the GhostBlockStore will
// be empty - never returning any values from the Has, HasMany, Get, or GetMany methods.
func NewGhostBlockStore(nomsPath string) (*GhostBlockStore, error) {
	ghostPath := filepath.Join(nomsPath, "ghostObjects.txt")
	f, err := os.Open(ghostPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return newGhostBlockStore(ghostPath, hash.HashSet{}), nil
		}
		// Other error, permission denied, etc, we want to hear about.
		return nil, err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	skiplist := hash.HashSet{}
	for scanner.Scan() {
		h := scanner.Text()
		if hash.IsValid(h) {
			skiplist.Insert(hash.Parse(h))
		} else {
			return nil, fmt.Errorf("invalid hash %s in ghostObjects.txt", h)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("failed to read ghostObjects.txt: %w", err)
	}

	return newGhostBlockStore(ghostPath, skiplist), nil
}

// newGhostBlockStore takes ownership of |ghosts|.
func newGhostBlockStore(ghostPath string, ghosts hash.HashSet) *GhostBlockStore {
	g := &GhostBlockStore{ghostObjectsFile: ghostPath}
	g.skippedRefs.Store(&ghosts)
	return g
}

// snapshot returns the current set of ghosts, which must not be modified. A
// generational store may hold a nil ghost store, which has none.
func (g *GhostBlockStore) snapshot() hash.HashSet {
	if g == nil {
		return nil
	}
	if ghosts := g.skippedRefs.Load(); ghosts != nil {
		return *ghosts
	}
	return nil
}

// Get returns a ghost chunk if the hash is in the ghostObjectsFile. Otherwise, it returns an empty chunk. Chunks returned
// by this code will always be ghost chunks, ie chunk.IsGhost() will always return true.
func (g *GhostBlockStore) Get(ctx context.Context, h hash.Hash) (chunks.Chunk, error) {
	if g.snapshot().Has(h) {
		return *chunks.NewGhostChunk(h), nil
	}
	return chunks.EmptyChunk, nil
}

func (g *GhostBlockStore) GetMany(ctx context.Context, hashes hash.HashSet, found func(context.Context, *chunks.Chunk)) error {
	ghosts := g.snapshot()
	for h := range hashes {
		if ghosts.Has(h) {
			found(ctx, chunks.NewGhostChunk(h))
		}
	}
	return nil
}

func (g *GhostBlockStore) GetManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker)) error {
	return g.getManyCompressed(ctx, hashes, found, gcDependencyMode_TakeDependency)
}

func (g *GhostBlockStore) getManyCompressed(ctx context.Context, hashes hash.HashSet, found func(context.Context, ToChunker), gcDepMode gcDependencyMode) error {
	getManyCompressedGhosts(ctx, g.snapshot(), hashes, found)
	return nil
}

// getManyCompressedGhosts calls |found| for each of |hashes| which is in |ghosts|.
func getManyCompressedGhosts(ctx context.Context, ghosts, hashes hash.HashSet, found func(context.Context, ToChunker)) {
	for h := range hashes {
		if ghosts.Has(h) {
			found(ctx, NewGhostCompressedChunk(h))
		}
	}
}

// PersistGhostHashes makes |hashes| the ghosts of this store, instead of the ones
// it had before. If that fails, the store and its file still have the previous ones.
func (g *GhostBlockStore) PersistGhostHashes(ctx context.Context, hashes hash.HashSet) error {
	if hashes.Size() == 0 {
		return fmt.Errorf("runtime error. PersistGhostHashes called with empty hash set")
	}

	g.persistMu.Lock()
	defer g.persistMu.Unlock()

	if err := g.replaceFile(hashes); err != nil {
		return fmt.Errorf("failed to persist ghost objects: %w", err)
	}

	ghosts := hashes.Copy()
	g.skippedRefs.Store(&ghosts)

	return nil
}

// replaceFile atomically replaces the contents of |ghostObjectsFile|. If it returns
// an error, the file is unchanged.
func (g *GhostBlockStore) replaceFile(hashes hash.HashSet) (err error) {
	previous, err := os.Stat(g.ghostObjectsFile)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	exists := err == nil

	dir := filepath.Dir(g.ghostObjectsFile)
	var f *os.File
	if exists {
		f, err = os.CreateTemp(dir, filepath.Base(g.ghostObjectsFile)+"-*")
	} else {
		f, err = createSibling(g.ghostObjectsFile, 0644)
	}
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = file.Remove(f.Name())
		}
	}()

	if err = errors.Join(g.writeHashes(f, hashes), f.Close()); err != nil {
		return err
	}
	if exists {
		if err = os.Chmod(f.Name(), previous.Mode().Perm()); err != nil {
			return err
		}
	}
	if g._testBeforeRenameHook != nil {
		g._testBeforeRenameHook(f.Name())
	}
	if err = file.Rename(f.Name(), g.ghostObjectsFile); err != nil {
		return err
	}
	// The new file is in place, whether or not this works. An error must not
	// make the caller believe that it still has the previous one.
	if serr := file.SyncDirectoryHandle(dir); serr != nil {
		logrus.WithError(serr).Warnf("failed to sync directory %s after replacing the list of ghost objects", dir)
	}
	return nil
}

// createSibling creates a file next to |path|, with a name derived from it. Unlike
// one made by os.CreateTemp, it has the permissions a new file at |path| would get:
// those in |perm|, except for the ones the umask of the process takes away.
func createSibling(path string, perm os.FileMode) (*os.File, error) {
	const maxAttempts = 10000
	for attempt := 1; ; attempt++ {
		name := path + "-" + strconv.FormatUint(rand.Uint64(), 10)
		f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
		if errors.Is(err, fs.ErrExist) && attempt < maxAttempts {
			continue
		}
		return f, err
	}
}

// writeHashes writes and syncs one line for each of |hashes|.
func (g *GhostBlockStore) writeHashes(f *os.File, hashes hash.HashSet) error {
	if g._testBeforeWriteHook != nil {
		g._testBeforeWriteHook(f)
	}
	w := bufio.NewWriter(f)
	for h := range hashes {
		if _, err := w.WriteString(h.String() + "\n"); err != nil {
			return err
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return f.Sync()
}

func (g *GhostBlockStore) Has(ctx context.Context, h hash.Hash) (bool, error) {
	return g.snapshot().Has(h), nil
}

// HasGhosts reports whether any ghost chunks are recorded, which is the case
// for a shallow clone whose unfetched history is represented by ghost chunks. A
// generational store may hold a nil ghost store, which reports no ghosts.
func (g *GhostBlockStore) HasGhosts() bool {
	return len(g.snapshot()) > 0
}

func (g *GhostBlockStore) HasMany(ctx context.Context, hashes hash.HashSet) (absent hash.HashSet, err error) {
	return g.hasMany(hashes)
}

func (g *GhostBlockStore) hasMany(hashes hash.HashSet) (absent hash.HashSet, err error) {
	ghosts := g.snapshot()
	absent = hash.HashSet{}
	for h := range hashes {
		if !ghosts.Has(h) {
			absent.Insert(h)
		}
	}
	return absent, nil
}

func (g *GhostBlockStore) refCheck(recs []hasRecord) (hash.HashSet, error) {
	ghosts := g.snapshot()
	absent := hash.HashSet{}
	for i := range recs {
		if !recs[i].has {
			if ghosts.Has(*recs[i].a) {
				recs[i].has = true
			} else {
				absent.Insert(*recs[i].a)
			}
		}
	}
	return absent, nil
}

func (g *GhostBlockStore) Put(ctx context.Context, c chunks.Chunk, getAddrs chunks.InsertAddrsCurry) error {
	panic("GhostBlockStore does not support Put")
}

func (g *GhostBlockStore) Version() string {
	// This should never be used, but it makes testing a bit more ergonomic in a few places.
	return constants.FormatDefaultString
}

func (g *GhostBlockStore) AccessMode() chunks.ExclusiveAccessMode {
	panic("GhostBlockStore does not support AccessMode")
}

func (g *GhostBlockStore) Rebase(ctx context.Context) error {
	panic("GhostBlockStore does not support Rebase")
}

func (g *GhostBlockStore) Root(ctx context.Context) (hash.Hash, error) {
	panic("GhostBlockStore does not support Root")
}

func (g *GhostBlockStore) Commit(ctx context.Context, current, last hash.Hash) (bool, error) {
	panic("GhostBlockStore does not support Commit")
}

func (g *GhostBlockStore) Stats() interface{} {
	panic("GhostBlockStore does not support Stats")
}

func (g *GhostBlockStore) StatsSummary() string {
	panic("GhostBlockStore does not support StatsSummary")
}

func (g *GhostBlockStore) Close() error {
	panic("GhostBlockStore does not support Close")
}

func (g *GhostBlockStore) Teardown(ctx context.Context) error {
	return nil
}
