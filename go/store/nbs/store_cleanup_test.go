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

package nbs

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/constants"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

type trackingManifest struct {
	manifest
	closed int
}

func (tm *trackingManifest) Close() error {
	tm.closed++
	return tm.manifest.Close()
}

type failingOpenPersister struct {
	tablePersister
	openErr error
	closed  int
}

func (fp *failingOpenPersister) Open(ctx context.Context, name hash.Hash, chunkCount uint32, opts openOpts, stats *Stats) (chunkSource, error) {
	return nil, fp.openErr
}

func (fp *failingOpenPersister) Close() error {
	fp.closed++
	return fp.tablePersister.Close()
}

func TestNewNomsBlockStoreClosesManifestAndPersisterOnRebaseError(t *testing.T) {
	ctx := context.Background()
	fm := &fakeManifest{}
	fm.set(constants.FormatDoltString, hash.Of([]byte("lock")), hash.Of([]byte("root")), []tableSpec{
		{name: hash.Of([]byte("table-1")), chunkCount: 1},
	}, nil)

	tm := &trackingManifest{manifest: fm}
	fp := &failingOpenPersister{
		tablePersister: newFakeTablePersister(&UnlimitedQuotaProvider{}),
		openErr:        syscall.EMFILE,
	}

	st, err := newNomsBlockStore(ctx, constants.FormatDoltString, tm, fp, &UnlimitedQuotaProvider{}, inlineConjoiner{maxTables: defaultMaxTables}, defaultMemTableSize)
	require.Nil(t, st)
	require.True(t, errors.Is(err, syscall.EMFILE), "expected EMFILE, got %v", err)
	require.Equal(t, 1, tm.closed, "manifest must be closed when rebase fails")
	require.Equal(t, 1, fp.closed, "persister must be closed when rebase fails")
}
