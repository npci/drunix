/*
Copyright National Payments Corporation of India. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statesqldb

import (
	"fmt"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/npci/drunix/core/ledger/internal/version"
	"github.com/npci/drunix/core/ledger/kvledger/txmgmt/statedb"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormLogger "gorm.io/gorm/logger"
)

// The tests in this file run against PostgreSQL and are skipped unless
// DRUNIX_TEST_SQLDB_DSN is set, for example:
//
//	DRUNIX_TEST_SQLDB_DSN="host=127.0.0.1 port=5432 user=postgres password=postgres dbname=drunix_test sslmode=disable" \
//	  go test ./core/ledger/kvledger/txmgmt/statedb/statesqldb/
//
// Set DRUNIX_TEST_SQLDB_PREPARE_STMT=false to run them without prepared
// statements. Each test works in a schema of its own and drops it at the end.

type iteratorTestEnv struct {
	db     *versionedDB
	client *gorm.DB
	schema string
}

func newIteratorTestEnv(t *testing.T) *iteratorTestEnv {
	t.Helper()
	dsn := os.Getenv("DRUNIX_TEST_SQLDB_DSN")
	if dsn == "" {
		t.Skip("set DRUNIX_TEST_SQLDB_DSN to run this test against PostgreSQL")
	}

	client, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger:          gormLogger.Default.LogMode(gormLogger.Silent),
		PrepareStmt:     os.Getenv("DRUNIX_TEST_SQLDB_PREPARE_STMT") != "false",
		CreateBatchSize: 100,
	})
	require.NoError(t, err)

	schema := fmt.Sprintf("itertest_%d", time.Now().UnixNano())
	sqlSchema, err := (&sqlClient{Client: client, Batchsize: 100}).NewSchema(schema, "peer", false)
	require.NoError(t, err)
	t.Cleanup(func() {
		client.Exec(fmt.Sprintf(`DROP SCHEMA IF EXISTS "%s" CASCADE`, schema))
		if sqlDB, err := client.DB(); err == nil {
			sqlDB.Close()
		}
	})

	return &iteratorTestEnv{
		db: &versionedDB{
			chainName:    schema,
			sqlSchema:    sqlSchema,
			versionCache: newCache(),
		},
		client: client,
		schema: schema,
	}
}

// put writes JSON values straight through the SQL schema, the way
// ApplyUpdates stores them.
func (e *iteratorTestEnv) put(t *testing.T, ns string, kvs map[string]string) {
	t.Helper()
	data := make(map[string]*statedb.VersionedValue, len(kvs))
	for key, value := range kvs {
		data[string(encodeDataKey(ns, key))] = &statedb.VersionedValue{
			Value:   []byte(value),
			Version: version.NewHeight(1, 1),
		}
	}
	require.NoError(t, e.db.sqlSchema.Set(data))
}

func (e *iteratorTestEnv) tables(t *testing.T) []string {
	t.Helper()
	var tables []string
	require.NoError(t, e.client.Raw(`SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = ? ORDER BY tablename`, e.schema).Scan(&tables).Error)
	return tables
}

func drain(t *testing.T, itr statedb.ResultsIterator) []string {
	t.Helper()
	var keys []string
	for {
		kv, err := itr.Next()
		require.NoError(t, err)
		if kv == nil {
			return keys
		}
		keys = append(keys, kv.Key)
	}
}

func numberedKeys(prefix string, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s%02d", prefix, i)
	}
	return keys
}

func asDocs(keys []string, doc string) map[string]string {
	kvs := make(map[string]string, len(keys))
	for _, key := range keys {
		kvs[key] = doc
	}
	return kvs
}

// rangeFixture writes 25 keys k00..k24 plus a, ab, b, ba to namespace cc, and
// a key to cc2 that must never show up in a cc scan.
func rangeFixture(t *testing.T, env *iteratorTestEnv) []string {
	t.Helper()
	keys := append(numberedKeys("k", 25), "a", "ab", "b", "ba")
	env.put(t, "cc", asDocs(keys, `{"v":1}`))
	env.put(t, "cc2", map[string]string{"a0": `{"v":2}`})
	sort.Strings(keys)
	return keys
}

func TestRangeScanReturnsTheWholeRange(t *testing.T) {
	env := newIteratorTestEnv(t)
	all := rangeFixture(t, env)

	cases := []struct {
		start, end string
		want       []string
	}{
		{"k00", "k20", numberedKeys("k", 20)}, // more than ten keys
		{"a", "b", []string{"a", "ab"}},       // end is exclusive; ba is not a prefix match
		{"a", "ab", []string{"a"}},
		{"ab", "b", []string{"ab"}},
		{"a", "a", nil},
		{"b", "a", nil},
		{"", "", all},                          // whole namespace
		{"k05", "", numberedKeys("k", 25)[5:]}, // to the end of the namespace
		{"", "ab", []string{"a"}},
	}
	for _, c := range cases {
		itr, err := env.db.GetStateRangeScanIterator("cc", c.start, c.end)
		require.NoError(t, err)
		require.Equal(t, c.want, drain(t, itr), "range [%q, %q)", c.start, c.end)
	}
}

func TestRangeScanPagesFollowTheBookmark(t *testing.T) {
	env := newIteratorTestEnv(t)
	all := rangeFixture(t, env)

	for _, pageSize := range []int32{1, 2, 7, 29, 50} {
		var got []string
		start := ""
		for pages := 0; ; pages++ {
			require.Less(t, pages, 100, "pagination does not end")
			itr, err := env.db.GetStateRangeScanIteratorWithPagination("cc", start, "", pageSize)
			require.NoError(t, err)
			page := drain(t, itr)
			require.LessOrEqual(t, len(page), int(pageSize))
			got = append(got, page...)
			start = itr.GetBookmarkAndClose()
			if start == "" {
				break
			}
		}
		require.Equal(t, all, got, "page size %d", pageSize)
	}

	// The upper bound holds on the last page too.
	itr, err := env.db.GetStateRangeScanIteratorWithPagination("cc", "k18", "k20", 1)
	require.NoError(t, err)
	require.Equal(t, []string{"k18"}, drain(t, itr))
	require.Equal(t, "k19", itr.GetBookmarkAndClose())
	itr, err = env.db.GetStateRangeScanIteratorWithPagination("cc", "k19", "k20", 1)
	require.NoError(t, err)
	require.Equal(t, []string{"k19"}, drain(t, itr))
	require.Equal(t, "", itr.GetBookmarkAndClose())
}

// The bookmark lookup used to treat the start key as a table name and create
// a table for it.
func TestRangeScanCreatesNoTables(t *testing.T) {
	env := newIteratorTestEnv(t)
	rangeFixture(t, env)
	before := env.tables(t)

	itr, err := env.db.GetStateRangeScanIteratorWithPagination("cc", "k03", "", 2)
	require.NoError(t, err)
	drain(t, itr)
	itr.GetBookmarkAndClose()

	require.Equal(t, before, env.tables(t))
}

func TestRangeScanCompositeKeys(t *testing.T) {
	env := newIteratorTestEnv(t)
	// Composite keys as the shim builds them: 0x00 objectType 0x00 attr 0x00.
	keys := []string{"\x00asset\x00a1\x00", "\x00asset\x00a2\x00", "\x00owner\x00o1\x00"}
	env.put(t, "cc", asDocs(keys, `{"v":1}`))

	itr, err := env.db.GetStateRangeScanIterator("cc", "\x00asset\x00", "\x00asset\x00"+string(rune(0x10FFFF)))
	require.NoError(t, err)
	require.Equal(t, keys[:2], drain(t, itr))
}

func TestRichQueryReturnsEveryMatch(t *testing.T) {
	env := newIteratorTestEnv(t)
	env.put(t, "cc", asDocs(numberedKeys("a", 25), `{"owner":"A"}`))
	env.put(t, "cc", asDocs(numberedKeys("b", 5), `{"owner":"B"}`))

	itr, err := env.db.ExecuteQuery("cc", `{"selector":{"owner":"A"}}`)
	require.NoError(t, err)
	require.Equal(t, numberedKeys("a", 25), drain(t, itr))
}

func TestRichQueryPagesFollowTheBookmark(t *testing.T) {
	env := newIteratorTestEnv(t)
	env.put(t, "cc", asDocs(numberedKeys("a", 25), `{"owner":"A"}`))
	env.put(t, "cc", asDocs(numberedKeys("b", 5), `{"owner":"B"}`))

	for _, pageSize := range []int32{1, 10, 25, 40} {
		var got []string
		bookmark := ""
		for pages := 0; ; pages++ {
			require.Less(t, pages, 100, "pagination does not end")
			itr, err := env.db.ExecuteQueryWithPagination("cc", `{"selector":{"owner":"A"}}`, bookmark, pageSize)
			require.NoError(t, err)
			page := drain(t, itr)
			require.LessOrEqual(t, len(page), int(pageSize))
			got = append(got, page...)
			bookmark = itr.GetBookmarkAndClose()
			if bookmark == "" {
				break
			}
		}
		require.Equal(t, numberedKeys("a", 25), got, "page size %d", pageSize)
	}
}

// GetTable strips the leading 'd' of an encoded key, so a bare namespace that
// starts with 'd' used to be looked up in the wrong table.
func TestRichQueryNamespaceStartingWithD(t *testing.T) {
	env := newIteratorTestEnv(t)
	env.put(t, "dcc", asDocs(numberedKeys("a", 3), `{"owner":"A"}`))

	itr, err := env.db.ExecuteQuery("dcc", `{"selector":{"owner":"A"}}`)
	require.NoError(t, err)
	require.Equal(t, numberedKeys("a", 3), drain(t, itr))
	require.NotContains(t, env.tables(t), "cc")
}

// A failing version lookup must return its error, not hang the commit path.
func TestGetVersionsReturnsSQLErrors(t *testing.T) {
	env := newIteratorTestEnv(t)
	env.put(t, "cc", map[string]string{"a": `{"v":1}`})
	require.NoError(t, env.client.Exec(fmt.Sprintf(`DROP TABLE "%s"."cc"`, env.schema)).Error)

	done := make(chan error, 1)
	go func() {
		_, err := env.db.sqlSchema.GetVersions([]*statedb.CompositeKey{{Namespace: "cc", Key: "a"}})
		done <- err
	}()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(20 * time.Second):
		t.Fatal("GetVersions did not return after a SQL error")
	}
}

// A selector that compiles to an OR must not widen the key bounds of a page.
func TestRichQueryOrStaysWithinBounds(t *testing.T) {
	env := newIteratorTestEnv(t)
	env.put(t, "cc", asDocs(numberedKeys("a", 5), `{"owner":"A","x":"1"}`))

	itr, err := env.db.ExecuteQueryWithPagination("cc", `{"selector":{"owner":"A","$or":[{"owner":"A"}]}}`, "a03", 10)
	require.NoError(t, err)
	require.Equal(t, []string{"a03", "a04"}, drain(t, itr))
}
