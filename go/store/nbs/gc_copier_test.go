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
	"fmt"
	"net/http"
	"path/filepath"
	"testing"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/store/blobstore"
	"github.com/nustiueudinastea/dolt/go/store/chunks"
	"github.com/nustiueudinastea/dolt/go/store/constants"
	"github.com/nustiueudinastea/dolt/go/store/hash"
)

func newTestRotatingGCCopier(t *testing.T) (*NomsBlockStore, *rotatingGCCopier, *UnlimitedQuotaProvider) {
	ctx := context.Background()
	q := NewUnlimitedMemQuotaProvider()
	st, err := NewLocalStore(ctx, constants.FormatDoltString, t.TempDir(), defaultMemTableSize, q, false)
	require.NoError(t, err)
	t.Cleanup(func() { st.Close() })
	tfp, ok := st.persister.(tableFilePersister)
	require.True(t, ok)
	// A 1-byte limit rotates on every chunk.
	gcc, err := newRotatingGCCopier(chunks.NoArchive, tfp, st, 1, false)
	require.NoError(t, err)
	return st, gcc, q
}

func addTestChunks(t *testing.T, gcc *rotatingGCCopier, prefix string, n int) {
	for i := 0; i < n; i++ {
		c := chunks.NewChunk([]byte(fmt.Sprintf("%s-%03d", prefix, i)))
		require.NoError(t, gcc.addChunk(context.Background(), ChunkToCompressedChunk(c)))
	}
}

// cancel must not release |specs| while rotate goroutines are still appending to it.
func TestRotatingGCCopierCancelWaitsForRotate(t *testing.T) {
	st, gcc, q := newTestRotatingGCCopier(t)
	addTestChunks(t, gcc, "rotate-cancel-chunk", 8)
	require.NoError(t, gcc.cancel(context.Background()))
	require.NoError(t, st.Close())
	require.Equal(t, uint64(0), q.Usage(), "leaked chunkSource references after cancel")
}

func TestRotatingGCCopierFinalizeThenCancel(t *testing.T) {
	ctx := context.Background()
	st, gcc, q := newTestRotatingGCCopier(t)
	addTestChunks(t, gcc, "finalize-cancel-chunk", 8)
	specs, err := gcc.finalize(ctx)
	require.NoError(t, err)
	require.Len(t, specs.specs, 8)
	require.Len(t, specs.sourceSet, 8)
	require.NoError(t, gcc.cancel(ctx))
	require.NoError(t, gcc.cancel(ctx))
	_, err = gcc.finalize(ctx)
	require.Error(t, err)
	require.NoError(t, st.Close())
	require.Equal(t, uint64(0), q.Usage(), "leaked chunkSource references after cancel")
}

// Sessions can keep committing to a store while GC is copying its chunks. Each
// rotate goroutine reads nbs.tables in newlyWrittenSources.append to open the
// table file it just wrote, and each Commit replaces nbs.tables. This test
// overlaps the two so that -race reports any unsynchronized access.
func TestRotatingGCCopierFinalizeWithConcurrentCommits(t *testing.T) {
	ctx := context.Background()
	st, gcc, _ := newTestRotatingGCCopier(t)

	started := make(chan struct{})
	stop := make(chan struct{})
	commitErr := make(chan error, 1)
	// The committing session: put a chunk and commit it as the new root, over
	// and over, until |stop| is closed.
	go func() {
		commitErr <- func() error {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return nil
				default:
				}
				root, err := st.Root(ctx)
				if err != nil {
					return err
				}
				c := chunks.NewChunk([]byte(fmt.Sprintf("concurrent-commit-%06d", i)))
				if err := st.Put(ctx, c, noopGetAddrs); err != nil {
					return err
				}
				if _, err := st.Commit(ctx, c.Hash(), root); err != nil {
					return err
				}
				if i == 0 {
					close(started)
				}
			}
		}()
	}()

	// Don't start copying until a commit has landed, so that commits are already
	// in progress when the first rotate goroutine runs.
	select {
	case <-started:
	case err := <-commitErr:
		require.NoError(t, err)
		t.Fatal("commit goroutine exited early")
	}
	// Every chunk rotates, so this spawns 16 goroutines which each call append.
	addTestChunks(t, gcc, "rotate-append-chunk", 16)
	// finalize waits for those goroutines. Stopping the commits only after it
	// returns keeps them running for every append.
	_, err := gcc.finalize(ctx)
	close(stop)
	require.NoError(t, <-commitErr)
	require.NoError(t, err)
	require.NoError(t, gcc.cancel(ctx))
}

// A GC which does not write incremental files must not hold a second table
// writer, with its temp file and buffers, open for the whole walk.
func TestMarkAndSweepSkipsUnusedRotatingGCCopier(t *testing.T) {
	ctx := context.Background()
	tmp := sinkTempDir(t)

	newSweeper := func(t *testing.T) (*NomsBlockStore, *UnlimitedQuotaProvider, chunks.Chunk, *markAndSweeper) {
		q := NewUnlimitedMemQuotaProvider()
		st, err := NewLocalStore(ctx, constants.FormatDoltString, makeInitializedLocalDir(t), defaultMemTableSize, q, false)
		require.NoError(t, err)
		c := chunks.NewChunk([]byte("the only chunk"))
		require.NoError(t, st.Put(ctx, c, noopGetAddrs))
		ok, err := st.Commit(ctx, c.Hash(), hash.Hash{})
		require.NoError(t, err)
		require.True(t, ok)

		noopAddrs := func(chunks.Chunk, func(hash.Hash) error) error { return nil }
		noopFilter := func(_ context.Context, hs hash.HashSet) (hash.HashSet, error) { return hs, nil }
		ms, err := st.MarkAndSweepChunks(ctx, noopAddrs, noopFilter, st, chunks.GCConfig{
			Mode:                chunks.GCMode_Full,
			IncrementalFileSize: chunks.IncrementalGCTablesDisabled,
		}, false)
		require.NoError(t, err)
		sweeper := ms.(*markAndSweeper)
		require.Nil(t, sweeper.incrementalGcc)
		require.NotNil(t, sweeper.gcc)
		files, err := filepath.Glob(filepath.Join(tmp, "buffered_file_byte_sink_*"))
		require.NoError(t, err)
		require.Len(t, files, 1)
		return st, q, c, sweeper
	}

	t.Run("Finalize", func(t *testing.T) {
		st, q, c, sweeper := newSweeper(t)
		require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(c.Hash())))
		fin, err := sweeper.Finalize(ctx)
		require.NoError(t, err)
		require.NoError(t, sweeper.Close(ctx))
		require.NoError(t, fin.SwapChunksInStore(ctx))
		require.NoError(t, fin.Close())
		got, err := st.Get(ctx, c.Hash())
		require.NoError(t, err)
		require.Equal(t, c.Data(), got.Data())
		require.NoError(t, st.Close())
		require.Zero(t, q.Usage())
		assertNoSinkFiles(t, tmp)
	})

	t.Run("CloseWithoutFinalize", func(t *testing.T) {
		st, q, c, sweeper := newSweeper(t)
		require.NoError(t, sweeper.SaveHashes(ctx, hash.NewHashSet(c.Hash())))
		require.NoError(t, sweeper.Close(ctx))
		require.NoError(t, sweeper.Close(ctx))
		require.NoError(t, st.Close())
		require.Zero(t, q.Usage())
		assertNoSinkFiles(t, tmp)
	})
}

// Checking whether a table file is already in S3 records stats about the read,
// so the copier has to have somewhere to put them.
func TestGCCopierExistsInS3(t *testing.T) {
	ctx := context.Background()
	s3p := awsTablePersister{s3: makeFakeS3(t), bucket: "bucket", limits: awsLimits{defaultS3PartSize, minS3PartSize, maxS3PartSize}, q: &UnlimitedQuotaProvider{}}
	c := ChunkToCompressedChunk(chunks.NewChunk([]byte("already uploaded")))

	// Upload the table file GC is about to produce.
	w, err := NewCmpChunkTableWriter(t.TempDir())
	require.NoError(t, err)
	defer w.Cancel()
	_, err = w.AddChunk(c)
	require.NoError(t, err)
	_, name, err := w.Finish()
	require.NoError(t, err)
	r, err := w.Reader()
	require.NoError(t, err)
	defer r.Close()
	split, err := w.ChunkDataLength()
	require.NoError(t, err)
	pending, err := s3p.CopyTableFile(ctx, r, name, w.FullLength(), split)
	require.NoError(t, err)
	require.NoError(t, pending.Close())

	st := &NomsBlockStore{stats: NewStats()}
	standard, err := st.newGCCopier(chunks.NoArchive, s3p)
	require.NoError(t, err)
	rotating, err := newRotatingGCCopier(chunks.NoArchive, s3p, st, 1<<20, false)
	require.NoError(t, err)
	for i, gcc := range []*gcCopier{standard, &rotating.gcCopier} {
		require.NoError(t, gcc.addChunk(ctx, c))
		specs, pending, err := gcc.copyTablesToDir(ctx)
		require.NoError(t, err)
		require.NoError(t, pending.Close())
		require.Equal(t, []tableSpec{{hash.Parse(name), 1}}, specs)
		require.EqualValues(t, i+1, st.stats.S3ReadLatency.Samples())
	}
}

func s3ResponseError(status int, err error) error {
	return &smithy.OperationError{ServiceID: "S3", OperationName: "GetObject", Err: &awshttp.ResponseError{
		ResponseError: &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
			Err:      err,
		},
	}}
}

// failingGetS3 fails every read of an object with |err|.
type failingGetS3 struct {
	*fakeS3
	err error
}

func (s failingGetS3) GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	return nil, s.err
}

func newS3TestPersister(svc S3APIV2) awsTablePersister {
	return awsTablePersister{s3: svc, bucket: "bucket", ns: "ns", limits: awsLimits{defaultS3PartSize, minS3PartSize, maxS3PartSize}, q: &UnlimitedQuotaProvider{}}
}

func TestS3Exists(t *testing.T) {
	ctx := context.Background()
	for name, err := range map[string]error{
		"NoSuchKey":         s3ResponseError(http.StatusNotFound, &s3types.NoSuchKey{}),
		"NotFound":          s3ResponseError(http.StatusNotFound, &s3types.NotFound{}),
		"GenericNoSuchKey":  s3ResponseError(http.StatusNotFound, &smithy.GenericAPIError{Code: "NoSuchKey"}),
		"NoSuchKeyOnly":     &s3types.NoSuchKey{},
		"StatusOnly":        s3ResponseError(http.StatusNotFound, errors.New("no body")),
		"StatusEmptyCode":   s3ResponseError(http.StatusNotFound, &smithy.GenericAPIError{}),
		"StatusNumericCode": s3ResponseError(http.StatusNotFound, &smithy.GenericAPIError{Code: "404"}),
		"StatusUnknownCode": s3ResponseError(http.StatusNotFound, &smithy.GenericAPIError{Code: "UnknownError"}),
	} {
		t.Run(name, func(t *testing.T) {
			ok, handle, err := newS3TestPersister(failingGetS3{makeFakeS3(t), err}).Exists(ctx, "name", 1, &Stats{})
			require.NoError(t, err)
			require.False(t, ok)
			require.Nil(t, handle)
		})
	}
	for name, want := range otherS3Errors() {
		t.Run(name, func(t *testing.T) {
			ok, handle, err := newS3TestPersister(failingGetS3{makeFakeS3(t), want}).Exists(ctx, "name", 1, &Stats{})
			require.ErrorIs(t, err, want)
			require.False(t, ok)
			require.Nil(t, handle)
		})
	}
}

// otherS3Errors returns errors which do not mean that an object does not exist.
func otherS3Errors() map[string]error {
	return map[string]error{
		"AccessDenied":           s3ResponseError(http.StatusForbidden, &smithy.GenericAPIError{Code: "AccessDenied"}),
		"InternalError":          s3ResponseError(http.StatusInternalServerError, &smithy.GenericAPIError{Code: "InternalError"}),
		"NoSuchBucket":           s3ResponseError(http.StatusNotFound, &s3types.NoSuchBucket{}),
		"NotFoundAccessDenied":   s3ResponseError(http.StatusNotFound, &smithy.GenericAPIError{Code: "AccessDenied"}),
		"NotFoundInvalidRequest": s3ResponseError(http.StatusNotFound, &smithy.GenericAPIError{Code: "InvalidRequest"}),
		"Network":                errors.New("connection refused"),
		"UnknownCode":            s3ResponseError(http.StatusInternalServerError, &smithy.GenericAPIError{Code: "UnknownError"}),
		"Canceled":               context.Canceled,
	}
}

// A table file GC produces usually is not in S3 yet.
func TestGCCopierToEmptyS3(t *testing.T) {
	ctx := context.Background()
	cs := []chunks.Chunk{chunks.NewChunk([]byte("a")), chunks.NewChunk([]byte("b")), chunks.NewChunk([]byte("c"))}
	newStore := func(t *testing.T, svc S3APIV2) (*NomsBlockStore, awsTablePersister) {
		s3p := newS3TestPersister(svc)
		st, err := newNomsBlockStore(ctx, constants.FormatDoltString, blobstoreManifest{blobstore.NewInMemoryBlobstore("")}, s3p, s3p.q, inlineConjoiner{maxTables: defaultMaxTables}, defaultMemTableSize)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, st.Close()) })
		require.NoError(t, st.ensureLoad(ctx))
		return st, s3p
	}
	requireUploaded := func(t *testing.T, svc *fakeS3, s3p awsTablePersister, specs []tableSpec) {
		t.Helper()
		require.Len(t, svc.data, len(specs))
		found := 0
		for _, spec := range specs {
			src, err := s3p.Open(ctx, spec.name, spec.chunkCount, openOpts{deepValidate: true}, &Stats{})
			require.NoError(t, err)
			for _, c := range cs {
				data, _, err := src.get(ctx, c.Hash(), nil, &Stats{})
				require.NoError(t, err)
				if data != nil {
					require.Equal(t, c.Data(), data)
					found++
				}
			}
			require.NoError(t, src.close())
		}
		require.Equal(t, len(cs), found)
	}

	for name, level := range map[string]chunks.GCArchiveLevel{"Table": chunks.NoArchive, "Archive": chunks.SimpleArchive} {
		t.Run("Standard"+name, func(t *testing.T) {
			svc := makeFakeS3(t)
			st, s3p := newStore(t, svc)
			gcc, err := st.newGCCopier(level, s3p)
			require.NoError(t, err)
			for _, c := range cs {
				require.NoError(t, gcc.addChunk(ctx, ChunkToCompressedChunk(c)))
			}
			specs, pending, err := gcc.copyTablesToDir(ctx)
			require.NoError(t, err)
			require.NoError(t, pending.Close())
			require.Len(t, specs, 1)
			requireUploaded(t, svc, s3p, specs)
		})
		t.Run("Rotating"+name, func(t *testing.T) {
			svc := makeFakeS3(t)
			st, s3p := newStore(t, svc)
			// This rotates on every chunk.
			gcc, err := newRotatingGCCopier(level, s3p, st, 1, false)
			require.NoError(t, err)
			for _, c := range cs {
				require.NoError(t, gcc.addChunk(ctx, ChunkToCompressedChunk(c)))
			}
			sources, err := gcc.finalize(ctx)
			require.NoError(t, err)
			require.Len(t, sources.specs, len(cs))
			requireUploaded(t, svc, s3p, sources.specs)
			require.NoError(t, gcc.cancel(ctx))
		})
		for errName, want := range otherS3Errors() {
			t.Run("Standard"+name+errName, func(t *testing.T) {
				svc := makeFakeS3(t)
				st, s3p := newStore(t, failingGetS3{svc, want})
				gcc, err := st.newGCCopier(level, s3p)
				require.NoError(t, err)
				require.NoError(t, gcc.addChunk(ctx, ChunkToCompressedChunk(cs[0])))
				_, _, err = gcc.copyTablesToDir(ctx)
				require.ErrorIs(t, err, want)
				require.Empty(t, svc.data)
			})
			t.Run("Rotating"+name+errName, func(t *testing.T) {
				svc := makeFakeS3(t)
				st, s3p := newStore(t, failingGetS3{svc, want})
				gcc, err := newRotatingGCCopier(level, s3p, st, 1<<20, false)
				require.NoError(t, err)
				require.NoError(t, gcc.addChunk(ctx, ChunkToCompressedChunk(cs[0])))
				_, err = gcc.finalize(ctx)
				require.ErrorIs(t, err, want)
				require.Empty(t, svc.data)
				require.NoError(t, gcc.cancel(ctx))
			})
		}
	}
}
