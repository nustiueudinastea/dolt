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

package merge_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"

	"github.com/nustiueudinastea/go-mysql-server/sql"
	"github.com/stretchr/testify/require"

	"github.com/nustiueudinastea/dolt/go/libraries/doltcore/doltdb"
	"github.com/nustiueudinastea/dolt/go/libraries/doltcore/doltdb/durable"
	"github.com/nustiueudinastea/dolt/go/libraries/doltcore/merge"
	"github.com/nustiueudinastea/dolt/go/libraries/doltcore/table/editor"
	"github.com/nustiueudinastea/dolt/go/store/prolly"
	"github.com/nustiueudinastea/dolt/go/store/prolly/tree"
	"github.com/nustiueudinastea/dolt/go/store/val"
)

// TestUniqueValidatorFlushedIndexMove verifies that moving a UNIQUE key to an
// earlier primary key succeeds cleanly even when intervening edits flush the
// merge validator's private secondary index before the old row is deleted or
// reassigned.
func TestUniqueValidatorFlushedIndexMove(t *testing.T) {
	uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, code int, val int, UNIQUE KEY uq_code (code))")

	cases := []struct {
		name string
		data dataTest
	}{
		{
			name: "delete old row after private index flush",
			data: dataTest{
				name: "delete after flush",
				ancestor: []sql.Row{
					sql.NewRow(10, 100, 1),
				},
				left: []sql.Row{
					sql.NewRow(10, 100, 1),
					sql.NewRow(30, 300, 3),
				},
				right: []sql.Row{
					sql.NewRow(5, 100, 5),
					sql.NewRow(6, 106, 6),
					sql.NewRow(7, 107, 7),
					sql.NewRow(8, 108, 8),
				},
			},
		},
		{
			name: "modify old row unique key after private index flush",
			data: dataTest{
				name: "modify after flush",
				ancestor: []sql.Row{
					sql.NewRow(10, 100, 1),
				},
				left: []sql.Row{
					sql.NewRow(10, 100, 1),
					sql.NewRow(30, 300, 3),
				},
				right: []sql.Row{
					sql.NewRow(5, 100, 5),
					sql.NewRow(6, 106, 6),
					sql.NewRow(7, 107, 7),
					sql.NewRow(8, 108, 8),
					sql.NewRow(10, 200, 1),
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, tc.data)

			var eo editor.Options
			mo := merge.MergeOpts{
				UniqueIndexPendingLimit: 1,
			}
			res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, mo)
			require.NoError(t, err)
			require.False(t, res.HasMergeArtifacts(), "unexpected merge artifacts: %+v", res.Stats)
			require.Zero(t, res.CountOfTablesWithConstraintViolations())

			tbl, ok, err := res.Root.GetTable(ctx, doltdb.TableName{Name: "t"})
			require.NoError(t, err)
			require.True(t, ok)
			arts, err := tbl.GetArtifacts(ctx)
			require.NoError(t, err)
			cnt, err := arts.Count()
			require.NoError(t, err)
			require.Zero(t, cnt, "expected zero leftover unique violation artifacts")
		})
	}
}

// TestUniqueValidatorClearPreservesOtherIndexViolation verifies that resolving a
// collision on one unique index clears only that index's artifact on the sole
// surviving row, preserving any violation that row still has on a second unique
// index.
func TestUniqueValidatorClearPreservesOtherIndexViolation(t *testing.T) {
	uniqSchema := sch("CREATE TABLE t (pk int PRIMARY KEY, u1 int, u2 int, UNIQUE KEY uq1 (u1), UNIQUE KEY uq2 (u2))")

	cases := []struct {
		name string
		data dataTest
	}{
		{
			name: "modify resolves uq1 while survivor still collides on uq2",
			data: dataTest{
				name:     "modify-u1-keep-u2",
				ancestor: []sql.Row{sql.NewRow(10, 100, 1000)},
				left:     []sql.Row{sql.NewRow(2, 200, 2000), sql.NewRow(10, 100, 1000)},
				right:    []sql.Row{sql.NewRow(5, 100, 2000), sql.NewRow(10, 101, 1000)},
			},
		},
		{
			name: "delete resolves uq1 while survivor still collides on uq2",
			data: dataTest{
				name:     "delete-u1-keep-u2",
				ancestor: []sql.Row{sql.NewRow(10, 100, 1000)},
				left:     []sql.Row{sql.NewRow(2, 200, 2000), sql.NewRow(10, 100, 1000)},
				right:    []sql.Row{sql.NewRow(5, 100, 2000)},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			a, l, r, _ := setupDataMergeTest(ctx, t, uniqSchema, tc.data)

			var eo editor.Options
			res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, eo, merge.MergeOpts{})
			require.NoError(t, err)
			require.Equal(t, 1, res.CountOfTablesWithConstraintViolations())

			tbl, ok, err := res.Root.GetTable(ctx, doltdb.TableName{Name: "t"})
			require.NoError(t, err)
			require.True(t, ok)
			arts, err := tbl.GetArtifacts(ctx)
			require.NoError(t, err)
			itr, err := durable.ProllyMapFromArtifactIndex(arts).IterAllCVs(ctx)
			require.NoError(t, err)
			var seenIdxNames []string
			for {
				art, err := itr.Next(ctx)
				if errors.Is(err, io.EOF) {
					break
				}
				require.NoError(t, err)
				require.Equal(t, prolly.ArtifactTypeUniqueKeyViol, art.ArtType)
				var cvm prolly.ConstraintViolationMeta
				require.NoError(t, json.Unmarshal(art.Metadata, &cvm))
				var meta merge.UniqCVMeta
				require.NoError(t, json.Unmarshal(cvm.VInfo, &meta))
				seenIdxNames = append(seenIdxNames, meta.Name)
			}
			require.Equal(t, []string{"uq2", "uq2"}, seenIdxNames)
		})
	}
}

// TestSendPatchesRowMergePolicyPreservesFirstError verifies that once the
// collision callback records an error, subsequent colliding rows do not invoke
// the row merge policy again or overwrite the first error.
func TestSendPatchesRowMergePolicyPreservesFirstError(t *testing.T) {
	ctx := context.Background()
	s := sch("CREATE TABLE t (pk int PRIMARY KEY, v int)")
	a, l, r, _ := setupDataMergeTest(ctx, t, s, dataTest{
		name:     "two-colliding-rows",
		ancestor: []sql.Row{sql.NewRow(1, 0), sql.NewRow(2, 0)},
		left:     []sql.Row{sql.NewRow(1, 10), sql.NewRow(2, 20)},
		right:    []sql.Row{sql.NewRow(1, 11), sql.NewRow(2, 21)},
	})

	errFirst := errors.New("first collision policy failure")
	errSecond := errors.New("second collision policy failure")
	calls := 0
	mo := merge.MergeOpts{
		RowMergePolicy: func(_ *sql.Context, _ merge.RowMergeInput) (val.Tuple, tree.RowMergeStatus, error) {
			calls++
			if calls == 1 {
				return nil, tree.RowMergeDefer, errFirst
			}
			return nil, tree.RowMergeDefer, errSecond
		},
	}
	_, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, editor.Options{}, mo)
	require.ErrorIs(t, err, errFirst)
	require.Equal(t, 1, calls, "collision callback must not re-enter RowMergePolicy after first error")
}

// TestPolicyResolvedDeletionRemovesSecondaryAndUniqueIndexEntries verifies that
// when a RowMergePolicy resolves a divergent modification (both left and right
// non-nil) to a deletion (nil, RowMergeResolved), both the unique-index
// validator and secondary-index merger remove the left-side row's entries.
func TestPolicyResolvedDeletionRemovesSecondaryAndUniqueIndexEntries(t *testing.T) {
	ctx := context.Background()
	s := sch("CREATE TABLE t (pk int PRIMARY KEY, code int, tag int, UNIQUE KEY uq_code (code), KEY idx_tag (tag))")
	// pk=10 is modified on both sides (so left != nil and right != nil), while
	// right inserts pk=20 reusing pk=10's unique code=100 (processed after pk=10)
	// and pk=5 reusing code=100 (processed before pk=10). Test both orderings.
	for _, tc := range []struct {
		name     string
		rightRow sql.Row
	}{
		{"later-pk-reuses-unique-key", sql.NewRow(20, 100, 8)},
		{"earlier-pk-reuses-unique-key", sql.NewRow(5, 100, 8)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, l, r, _ := setupDataMergeTest(ctx, t, s, dataTest{
				name:     tc.name,
				ancestor: []sql.Row{sql.NewRow(10, 100, 7)},
				left:     []sql.Row{sql.NewRow(10, 100, 70)},
				right:    []sql.Row{sql.NewRow(10, 200, 71), tc.rightRow},
			})

			mo := merge.MergeOpts{
				RowMergePolicy: func(_ *sql.Context, _ merge.RowMergeInput) (val.Tuple, tree.RowMergeStatus, error) {
					return nil, tree.RowMergeResolved, nil
				},
			}
			res, err := merge.MergeRoots(sql.NewContext(ctx), doltdb.SimpleTableResolver{}, l, r, a, rootish{r}, rootish{a}, editor.Options{}, mo)
			require.NoError(t, err)
			require.False(t, res.HasMergeArtifacts(), "unexpected merge artifacts: %+v", res.Stats)
			require.Zero(t, res.CountOfTablesWithConstraintViolations())

			tbl, ok, err := res.Root.GetTable(ctx, doltdb.TableName{Name: "t"})
			require.NoError(t, err)
			require.True(t, ok)

			tblSch, err := tbl.GetSchema(ctx)
			require.NoError(t, err)
			idxSet, err := tbl.GetIndexSet(ctx)
			require.NoError(t, err)
			for _, idxName := range []string{"uq_code", "idx_tag"} {
				idxData, err := idxSet.GetIndex(ctx, tblSch, nil, idxName)
				require.NoError(t, err)
				cnt, err := idxData.Count()
				require.NoError(t, err)
				require.Equal(t, uint64(1), cnt, "index %s should contain only the surviving row, not deleted pk=10", idxName)
			}
		})
	}
}
