// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var rewriteManifestsIdent = table.Identifier{"db", "events"}

type rewriteManifestsOutput struct {
	Output
	results []RewriteManifestsResult
	errors  []error
}

func (o *rewriteManifestsOutput) RewriteManifestsResult(result RewriteManifestsResult) {
	o.results = append(o.results, result)
}

func (o *rewriteManifestsOutput) Error(err error) {
	o.errors = append(o.errors, err)
}

func newRewriteManifestsCatalog(t *testing.T) *danglingDeletesCatalog {
	t.Helper()

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder,
		filepath.ToSlash(t.TempDir()), iceberg.Properties{
			table.PropertyFormatVersion:   "2",
			table.ManifestMergeEnabledKey: "false",
		})
	require.NoError(t, err)

	return &danglingDeletesCatalog{meta: meta}
}

func appendRewriteManifestsRows(t *testing.T, cat catalog.Catalog, count int) {
	t.Helper()
	ctx := t.Context()

	for i := range count {
		tbl, err := cat.LoadTable(ctx, rewriteManifestsIdent)
		require.NoError(t, err)

		arrowSchema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
		require.NoError(t, err)
		arrTable, err := array.TableFromJSON(memory.DefaultAllocator, arrowSchema,
			[]string{fmt.Sprintf(`[{"id": %d}]`, i)})
		require.NoError(t, err)
		tbl, err = tbl.AppendTable(ctx, arrTable, arrTable.NumRows(), nil)
		arrTable.Release()
		require.NoError(t, err)
		require.NotNil(t, tbl.CurrentSnapshot())
	}
}

func runRewriteManifestsCmd(t *testing.T, out *rewriteManifestsOutput, cat catalog.Catalog) int {
	t.Helper()

	return captureExit(func() {
		runRewriteManifests(t.Context(), out, cat, &RewriteManifestsCmd{TableID: "db.events"})
	})
}

func TestRunRewriteManifestsReportsRewrite(t *testing.T) {
	cat := newRewriteManifestsCatalog(t)
	appendRewriteManifestsRows(t, cat, 3)
	cat.commits = 0
	out := &rewriteManifestsOutput{}

	require.Zero(t, runRewriteManifestsCmd(t, out, cat))
	require.Empty(t, out.errors)
	require.Len(t, out.results, 1)
	assert.Equal(t, RewriteManifestsResult{
		Table:                  "db.events",
		RewrittenManifestCount: 3,
		AddedManifestCount:     1,
	}, out.results[0])
	assert.Equal(t, 1, cat.commits)
}

func TestRunRewriteManifestsReportsNoOpReasons(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(*testing.T, *danglingDeletesCatalog)
		reason string
	}{
		{
			name:   "no current snapshot",
			reason: table.NoOpNoSnapshot.String(),
		},
		{
			name: "already optimal",
			setup: func(t *testing.T, cat *danglingDeletesCatalog) {
				appendRewriteManifestsRows(t, cat, 1)
			},
			reason: table.NoOpAlreadyOptimal.String(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cat := newRewriteManifestsCatalog(t)
			if tt.setup != nil {
				tt.setup(t, cat)
			}
			cat.commits = 0
			out := &rewriteManifestsOutput{}

			require.Zero(t, runRewriteManifestsCmd(t, out, cat))
			require.Empty(t, out.errors)
			require.Len(t, out.results, 1)
			assert.Equal(t, tt.reason, out.results[0].NoOpReason)
			assert.Zero(t, out.results[0].RewrittenManifestCount)
			assert.Zero(t, out.results[0].AddedManifestCount)
			assert.Zero(t, cat.commits)
		})
	}
}

func TestJSONOutputRewriteManifestsResult(t *testing.T) {
	oldStdout := os.Stdout
	r, w, err := os.Pipe()
	require.NoError(t, err)
	os.Stdout = w
	t.Cleanup(func() {
		w.Close()
		os.Stdout = oldStdout
	})

	jsonOutput{}.RewriteManifestsResult(RewriteManifestsResult{
		Table:                  "db.events",
		RewrittenManifestCount: 3,
		AddedManifestCount:     1,
	})
	w.Close()

	var buf bytes.Buffer
	_, err = buf.ReadFrom(r)
	require.NoError(t, err)
	assert.JSONEq(t, `{"table":"db.events","rewritten_manifest_count":3,"added_manifest_count":1}`, buf.String())

	var decoded RewriteManifestsResult
	require.NoError(t, json.Unmarshal(buf.Bytes(), &decoded))
	assert.Empty(t, decoded.NoOpReason)
}

func TestTextOutputRewriteManifestsResult(t *testing.T) {
	tests := []struct {
		name     string
		result   RewriteManifestsResult
		expected string
	}{
		{
			name:     "rewrite",
			result:   RewriteManifestsResult{RewrittenManifestCount: 12, AddedManifestCount: 2},
			expected: "Rewrote 12 manifests into 2.\n",
		},
		{
			name:     "no snapshot",
			result:   RewriteManifestsResult{NoOpReason: table.NoOpNoSnapshot.String()},
			expected: "Table has no current snapshot; nothing to rewrite.\n",
		},
		{
			name:     "already optimal",
			result:   RewriteManifestsResult{NoOpReason: table.NoOpAlreadyOptimal.String()},
			expected: "Manifests already optimal; nothing to rewrite.\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oldStdout := os.Stdout
			r, w, err := os.Pipe()
			require.NoError(t, err)
			os.Stdout = w

			textOutput{}.RewriteManifestsResult(tt.result)
			require.NoError(t, w.Close())
			os.Stdout = oldStdout
			t.Cleanup(func() {
				r.Close()
				os.Stdout = oldStdout
			})

			got, err := io.ReadAll(r)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, string(got))
		})
	}
}
