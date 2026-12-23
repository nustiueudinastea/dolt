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

//go:build unix

package nbs

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/hash"
)

func TestGhostBlockStorePermissions(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		umask int
		want  os.FileMode
	}{
		{0o077, 0o600},
		{0o027, 0o640},
		{0o022, 0o644},
		{0, 0o644},
	} {
		t.Run(c.want.String(), func(t *testing.T) {
			dir := t.TempDir()
			bs, err := NewGhostBlockStore(dir)
			require.NoError(t, err)
			// This is for the whole process, but no other test runs in the meantime.
			old := syscall.Umask(c.umask)
			defer syscall.Umask(old)

			persist := func(name string) os.FileMode {
				t.Helper()
				require.NoError(t, bs.PersistGhostHashes(ctx, hash.NewHashSet(hash.Of([]byte(name)))))
				entries, err := os.ReadDir(dir)
				require.NoError(t, err)
				require.Len(t, entries, 1, "left a temporary file behind")
				info, err := entries[0].Info()
				require.NoError(t, err)
				require.Equal(t, "ghostObjects.txt", info.Name())
				return info.Mode().Perm()
			}
			require.Equal(t, c.want, persist("first"))
			require.Equal(t, c.want, persist("second"))
			// Including permissions which the umask would take away.
			for _, mode := range []os.FileMode{0o664, 0o600, 0o440} {
				require.NoError(t, os.Chmod(filepath.Join(dir, "ghostObjects.txt"), mode))
				require.Equal(t, mode, persist(mode.String()))
			}
		})
	}
}
