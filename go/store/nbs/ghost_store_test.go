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
	"bufio"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

func TestGhostBlockStore(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir()
	bs, err := NewGhostBlockStore(path)
	require.NoError(t, err)
	ghost, absent := hash.Parse("ifho8m890r9787lrpthif5ce6ru353fr"), hash.Parse("6af71afc2ea0hmp4olev0vp9q1q5gvb1")
	require.NoError(t, bs.PersistGhostHashes(context.Background(), hash.NewHashSet(ghost)))
	t.Run("Get", func(t *testing.T) {
		t.Run("Ghost", func(t *testing.T) {
			c, err := bs.Get(ctx, ghost)
			require.NoError(t, err)
			require.True(t, c.IsGhost())
		})
		t.Run("Absent", func(t *testing.T) {
			c, err := bs.Get(ctx, absent)
			require.NoError(t, err)
			require.False(t, c.IsGhost())
			require.True(t, c.IsEmpty())
		})
	})
	t.Run("Has", func(t *testing.T) {
		t.Run("Ghost", func(t *testing.T) {
			h, err := bs.Has(ctx, ghost)
			require.NoError(t, err)
			require.True(t, h)
		})
		t.Run("Absent", func(t *testing.T) {
			h, err := bs.Has(ctx, absent)
			require.NoError(t, err)
			require.False(t, h)
		})
	})
	t.Run("HasMany", func(t *testing.T) {
		a, err := bs.HasMany(ctx, hash.NewHashSet(absent, ghost))
		require.NoError(t, err)
		require.Len(t, a, 1)
		require.True(t, a.Has(absent))
		require.False(t, a.Has(ghost))
	})
	t.Run("GetMany", func(t *testing.T) {
		var got []chunks.Chunk
		err := bs.GetMany(ctx, hash.NewHashSet(absent, ghost), func(_ context.Context, c *chunks.Chunk) {
			got = append(got, *c)
		})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.True(t, got[0].IsGhost())
		require.Equal(t, ghost, got[0].Hash())
	})
	t.Run("GetManyCompressed", func(t *testing.T) {
		var got []ToChunker
		err := bs.GetManyCompressed(ctx, hash.NewHashSet(absent, ghost), func(_ context.Context, c ToChunker) {
			got = append(got, c)
		})
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.True(t, got[0].IsGhost())
		require.Equal(t, ghost, got[0].Hash())
	})
	t.Run("HasGhosts", func(t *testing.T) {
		require.True(t, bs.HasGhosts())
		empty, err := NewGhostBlockStore(t.TempDir())
		require.NoError(t, err)
		require.False(t, empty.HasGhosts())
	})
}

func TestGhostBlockStoreHasGhostsNil(t *testing.T) {
	// GenerationalNBS may hold a nil ghost store, so HasGhosts must not panic.
	var bs *GhostBlockStore
	require.False(t, bs.HasGhosts())
}

func TestGhostBlockStorePersistFailure(t *testing.T) {
	ctx := context.Background()
	oldGhost, newGhost := hash.Of([]byte("old")), hash.Of([]byte("new"))
	for _, c := range []struct {
		name string
		fail func(bs *GhostBlockStore)
	}{
		{"Write", func(bs *GhostBlockStore) {
			bs._testBeforeWriteHook = func(temp *os.File) { _ = temp.Close() }
		}},
		{"Rename", func(bs *GhostBlockStore) {
			bs._testBeforeRenameHook = func(tempPath string) { _ = os.Remove(tempPath) }
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			bs, err := NewGhostBlockStore(dir)
			require.NoError(t, err)
			// requireGhost checks what is in memory, in the file, and in the directory.
			requireGhost := func(want, not hash.Hash) {
				t.Helper()
				reloaded, err := NewGhostBlockStore(dir)
				require.NoError(t, err)
				for _, s := range []*GhostBlockStore{bs, reloaded} {
					has, err := s.Has(ctx, want)
					require.NoError(t, err)
					require.True(t, has)
					has, err = s.Has(ctx, not)
					require.NoError(t, err)
					require.False(t, has)
				}
				entries, err := os.ReadDir(dir)
				require.NoError(t, err)
				require.Len(t, entries, 1, "left a temporary file behind")
			}

			// Without a previous file, there is still none after a failure.
			c.fail(bs)
			require.Error(t, bs.PersistGhostHashes(ctx, hash.NewHashSet(oldGhost)))
			require.False(t, bs.HasGhosts())
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Empty(t, entries)

			bs._testBeforeWriteHook, bs._testBeforeRenameHook = nil, nil
			require.NoError(t, bs.PersistGhostHashes(ctx, hash.NewHashSet(oldGhost)))
			requireGhost(oldGhost, newGhost)

			c.fail(bs)
			require.Error(t, bs.PersistGhostHashes(ctx, hash.NewHashSet(newGhost)))
			requireGhost(oldGhost, newGhost)

			bs._testBeforeWriteHook, bs._testBeforeRenameHook = nil, nil
			require.NoError(t, bs.PersistGhostHashes(ctx, hash.NewHashSet(newGhost)))
			requireGhost(newGhost, oldGhost)
		})
	}
}

func TestGhostBlockStoreReloadScanError(t *testing.T) {
	dir := t.TempDir()
	// The first line is fine, but the scanner gives up on the second.
	contents := hash.Of([]byte("ghost")).String() + "\n" + strings.Repeat("0", bufio.MaxScanTokenSize+1) + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ghostObjects.txt"), []byte(contents), 0o644))
	_, err := NewGhostBlockStore(dir)
	require.ErrorIs(t, err, bufio.ErrTooLong)
}
