/*
Copyright National Payments Corporation of India. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statesqldb

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/npci/drunix/common/metrics/disabled"
	"github.com/npci/drunix/core/ledger/internal/version"
	"github.com/npci/drunix/core/ledger/kvledger/txmgmt/statedb"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormLogger "gorm.io/gorm/logger"
)

// The tests in this file run against a PostgreSQL-compatible database
// (PostgreSQL, or YugabyteDB through YSQL). They are skipped unless
// DRUNIX_TEST_SQLDB_DSN is set, for example:
//
//	DRUNIX_TEST_SQLDB_DSN="host=127.0.0.1 port=5432 user=postgres dbname=drunix_test sslmode=disable" \
//	  go test ./core/ledger/kvledger/txmgmt/statedb/statesqldb/
//
// Each test works in a schema of its own and drops it when it ends. The tests
// use prepared statements, as the peer does by default; set
// DRUNIX_TEST_SQLDB_PREPARE_STMT=false to run them without.
const (
	testDSNEnv         = "DRUNIX_TEST_SQLDB_DSN"
	testPrepareStmtEnv = "DRUNIX_TEST_SQLDB_PREPARE_STMT"
)

type sqlTestEnv struct {
	db      *versionedDB
	client  *gorm.DB
	redis   *recordingRedis
	schema  string
	queries *atomic.Int64
}

func newSQLTestEnv(t testing.TB, batchSize int) *sqlTestEnv {
	t.Helper()
	dsn := os.Getenv(testDSNEnv)
	if dsn == "" {
		t.Skipf("set %s to run this test against PostgreSQL or YugabyteDB", testDSNEnv)
	}

	// The same options the peer uses (see newSqlClient), with logging off.
	client, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		Logger:          gormLogger.Default.LogMode(gormLogger.Silent),
		PrepareStmt:     os.Getenv(testPrepareStmtEnv) != "false",
		CreateBatchSize: batchSize,
	})
	require.NoError(t, err)

	queries := &atomic.Int64{}
	count := func(*gorm.DB) { queries.Add(1) }
	require.NoError(t, client.Callback().Query().Before("gorm:query").Register("test:count_query", count))
	require.NoError(t, client.Callback().Row().Before("gorm:row").Register("test:count_row", count))

	schema := fmt.Sprintf("sqldbtest_%d", time.Now().UnixNano())
	sqlSchema, err := (&sqlClient{Client: client, Batchsize: batchSize}).NewSchema(schema, "peer", false)
	require.NoError(t, err)
	t.Cleanup(func() {
		client.Exec(fmt.Sprintf(`DROP SCHEMA IF EXISTS "%s" CASCADE`, schema))
		if sqlDB, err := client.DB(); err == nil {
			sqlDB.Close()
		}
	})

	redis := newRecordingRedis(&callLog{})
	return &sqlTestEnv{
		db: &versionedDB{
			chainName:    schema,
			redisSchema:  redis,
			sqlSchema:    sqlSchema,
			metrics:      NewMetrics(&disabled.Provider{}),
			versionCache: newCache(),
		},
		client:  client,
		redis:   redis,
		schema:  schema,
		queries: queries,
	}
}

func (e *sqlTestEnv) sqlSchema() *sqlSchema {
	return e.db.sqlSchema.(*sqlSchema)
}

func (e *sqlTestEnv) table(name string) string {
	return fmt.Sprintf(`"%s"."%s"`, e.schema, name)
}

func (e *sqlTestEnv) exec(t *testing.T, format string, args ...interface{}) {
	t.Helper()
	require.NoError(t, e.client.Exec(fmt.Sprintf(format, args...)).Error)
}

// createTable creates the table of a namespace before anything is written to
// it, so a test can add a column to it the way a schema update would.
func (e *sqlTestEnv) createTable(t testing.TB, namespace string) {
	t.Helper()
	require.NoError(t, e.sqlSchema().tableCache.CreateIfNotExists(namespace))
}

func (e *sqlTestEnv) requireValue(t *testing.T, ns, key, json string, blockNum, txNum uint64) {
	t.Helper()
	value, err := e.db.GetState(ns, key)
	require.NoError(t, err)
	require.NotNil(t, value, "%s/%s should exist", ns, key)
	require.JSONEq(t, json, string(value.Value), "%s/%s", ns, key)
	require.Equal(t, version.NewHeight(blockNum, txNum), value.Version, "%s/%s", ns, key)
}

func (e *sqlTestEnv) requireAbsent(t *testing.T, ns, key string) {
	t.Helper()
	value, err := e.db.GetState(ns, key)
	require.NoError(t, err)
	require.Nil(t, value, "%s/%s should not exist", ns, key)
}

// status reads the status column of an asset row.
func (e *sqlTestEnv) status(t *testing.T, key string) *string {
	t.Helper()
	var value *string
	require.NoError(t, e.client.Raw(fmt.Sprintf(`SELECT status FROM %s WHERE key = ?`, e.table("assets")), encodeDataKey("assets", key)).Row().Scan(&value))
	return value
}

// storedLifecycleValue reads a row of the lifecycle table from the database
// itself, past the in-memory cache. It returns nil for an absent row.
func (e *sqlTestEnv) storedLifecycleValue(t *testing.T, encodedKey string) []byte {
	t.Helper()
	var row DBValue
	err := e.client.Table(e.schema+".peer_lifecycle").
		Select("key", "block_number", "transaction_number", "db_metadata", "db_value").
		Where("key = ?", []byte(encodedKey)).Scan(&row).Error
	require.NoError(t, err)
	if row.Key == nil {
		return nil
	}
	return row.DBValue
}

// failLifecycleWrites makes the next n inserts into the lifecycle table, the
// table that holds the savepoint, fail with the given SQLSTATE. 40001 is the
// serialization failure YugabyteDB also reports for a read restart. With
// atCommit the error is raised when the transaction commits, not at the
// insert; an upsert of an existing row counts as an insert there too. A
// sequence counts the inserts, because a sequence is not rolled back
// with the transaction. It returns a function that tells how many inserts were
// tried.
func (e *sqlTestEnv) failLifecycleWrites(t *testing.T, n int, sqlState string, atCommit bool) func() int {
	t.Helper()
	e.exec(t, `CREATE SEQUENCE "%s".lifecycle_inserts`, e.schema)
	e.exec(t, `CREATE FUNCTION "%[1]s".fail_lifecycle_inserts() RETURNS trigger AS $$
BEGIN
	IF nextval('"%[1]s".lifecycle_inserts') <= %[2]d THEN
		RAISE EXCEPTION 'simulated failure %[3]s' USING ERRCODE = '%[3]s';
	END IF;
	RETURN NEW;
END $$ LANGUAGE plpgsql`, e.schema, n, sqlState)
	if atCommit {
		e.exec(t, `CREATE CONSTRAINT TRIGGER fail_lifecycle_inserts AFTER INSERT OR UPDATE ON %s DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION "%s".fail_lifecycle_inserts()`, e.table("peer_lifecycle"), e.schema)
	} else {
		e.exec(t, `CREATE TRIGGER fail_lifecycle_inserts BEFORE INSERT ON %s FOR EACH ROW EXECUTE FUNCTION "%s".fail_lifecycle_inserts()`, e.table("peer_lifecycle"), e.schema)
	}
	return func() int {
		var tried int
		require.NoError(t, e.client.Raw(fmt.Sprintf(`SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM "%s".lifecycle_inserts`, e.schema)).Scan(&tried).Error)
		return tried
	}
}

// storedSavepoint reads the savepoint row from the database itself, past the
// in-memory cache.
func (e *sqlTestEnv) storedSavepoint(t *testing.T) *version.Height {
	t.Helper()
	var row DBValue
	err := e.client.Table(e.schema+".peer_lifecycle").
		Select("key", "block_number", "transaction_number", "db_metadata", "db_value").
		Where("key = ?", []byte(savePointKey)).Scan(&row).Error
	require.NoError(t, err)
	if row.Key == nil {
		return nil
	}
	height, _, err := version.NewHeightFromBytes(row.DBValue)
	require.NoError(t, err)
	return height
}

func TestApplyUpdatesCommitsTheWholeBlock(t *testing.T) {
	// A batch size of 2 makes the block span several INSERT and DELETE statements.
	env := newSQLTestEnv(t, 2)

	block1 := statedb.NewUpdateBatch()
	for i := 1; i <= 5; i++ {
		block1.Put("accounts", fmt.Sprintf("a%d", i), []byte(fmt.Sprintf(`{"balance":%d}`, i*10)), version.NewHeight(1, uint64(i)))
	}
	block1.Put("assets", "x1", []byte(`{"owner":"a1"}`), version.NewHeight(1, 6))
	block1.Put("_lifecycle", "namespaces/fields/assets/Sequence", []byte{0x08, 0x01}, version.NewHeight(1, 7))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 7)))

	block2 := statedb.NewUpdateBatch()
	block2.Delete("accounts", "a1", version.NewHeight(2, 0))
	block2.Delete("accounts", "a2", version.NewHeight(2, 0))
	block2.Delete("accounts", "a3", version.NewHeight(2, 0))
	block2.Put("accounts", "a4", []byte(`{"balance":41}`), version.NewHeight(2, 1))
	block2.Put("accounts", "a6", []byte(`{"balance":60}`), version.NewHeight(2, 1))
	block2.Put("assets", "x2", []byte(`{"owner":"a6"}`), version.NewHeight(2, 1))
	require.NoError(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 1)))

	env.requireAbsent(t, "accounts", "a1")
	env.requireAbsent(t, "accounts", "a2")
	env.requireAbsent(t, "accounts", "a3")
	env.requireValue(t, "accounts", "a4", `{"balance":41}`, 2, 1)
	env.requireValue(t, "accounts", "a5", `{"balance":50}`, 1, 5)
	env.requireValue(t, "accounts", "a6", `{"balance":60}`, 2, 1)
	env.requireValue(t, "assets", "x1", `{"owner":"a1"}`, 1, 6)
	env.requireValue(t, "assets", "x2", `{"owner":"a6"}`, 2, 1)

	lifecycleValue, err := env.db.GetState("_lifecycle", "namespaces/fields/assets/Sequence")
	require.NoError(t, err)
	require.Equal(t, []byte{0x08, 0x01}, lifecycleValue.Value)
	require.Equal(t, []byte{0x08, 0x01}, env.storedLifecycleValue(t, string(encodeDataKey("_lifecycle", "namespaces/fields/assets/Sequence"))))

	require.Equal(t, version.NewHeight(2, 1), env.storedSavepoint(t))
	savepoint, err := env.db.GetLatestSavePoint()
	require.NoError(t, err)
	require.Equal(t, version.NewHeight(2, 1), savepoint)

	// Only block 1 touched the _lifecycle namespace.
	marker, err := env.db.GetState("", "LAST_LIFECYCLE_BLOCK_NUMBER")
	require.NoError(t, err)
	require.Equal(t, version.NewHeight(1, 7).ToBytes(), marker.Value)

	require.Equal(t, []uint64{1, 2}, env.redis.recordedHeights())
}

func TestApplyUpdatesFailureLeavesThePreviousBlockIntact(t *testing.T) {
	env := newSQLTestEnv(t, 100)

	// A typed column, as a schema update adds, lets one bad row fail the block
	// after other rows of the same block have been sent.
	env.createTable(t, "assets")
	env.exec(t, `ALTER TABLE %s ADD COLUMN status text CONSTRAINT status_known CHECK (status IN ('active', 'frozen'))`, env.table("assets"))

	block1 := statedb.NewUpdateBatch()
	block1.Put("accounts", "a1", []byte(`{"balance":100}`), version.NewHeight(1, 0))
	block1.Put("accounts", "a2", []byte(`{"balance":50}`), version.NewHeight(1, 1))
	block1.Put("assets", "x1", []byte(`{"status":"active"}`), version.NewHeight(1, 2))
	block1.Put("_lifecycle", "namespaces/fields/assets/Sequence", []byte("v1"), version.NewHeight(1, 2))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 2)))

	block2 := statedb.NewUpdateBatch()
	block2.Put("accounts", "a1", []byte(`{"balance":90}`), version.NewHeight(2, 0))
	block2.Delete("accounts", "a2", version.NewHeight(2, 0))
	block2.Put("accounts", "a3", []byte(`{"balance":10}`), version.NewHeight(2, 0))
	block2.Put("_lifecycle", "namespaces/fields/assets/Sequence", []byte("v2"), version.NewHeight(2, 0))
	block2.Put("assets", "x1", []byte(`{"status":"stolen"}`), version.NewHeight(2, 1))
	require.Error(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 1)))

	// None of block 2 is in the database.
	env.requireValue(t, "accounts", "a1", `{"balance":100}`, 1, 0)
	env.requireValue(t, "accounts", "a2", `{"balance":50}`, 1, 1)
	env.requireAbsent(t, "accounts", "a3")
	env.requireValue(t, "assets", "x1", `{"status":"active"}`, 1, 2)
	require.Equal(t, []byte("v1"), env.storedLifecycleValue(t, string(encodeDataKey("_lifecycle", "namespaces/fields/assets/Sequence"))))
	require.Equal(t, version.NewHeight(1, 2), env.storedSavepoint(t))
	require.Equal(t, []uint64{1}, env.redis.recordedHeights())

	// The in-memory cache still matches the database.
	cached, err := env.db.GetState("_lifecycle", "namespaces/fields/assets/Sequence")
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), cached.Value)
	savepoint, err := env.db.GetLatestSavePoint()
	require.NoError(t, err)
	require.Equal(t, version.NewHeight(1, 2), savepoint)

	// The same block applies once the bad value is corrected, as on a replay.
	block2.Put("assets", "x1", []byte(`{"status":"frozen"}`), version.NewHeight(2, 1))
	require.NoError(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 1)))
	env.requireValue(t, "accounts", "a1", `{"balance":90}`, 2, 0)
	env.requireAbsent(t, "accounts", "a2")
	env.requireValue(t, "accounts", "a3", `{"balance":10}`, 2, 0)
	env.requireValue(t, "assets", "x1", `{"status":"frozen"}`, 2, 1)
	require.Equal(t, version.NewHeight(2, 1), env.storedSavepoint(t))
	require.Equal(t, []uint64{1, 2}, env.redis.recordedHeights())
}

func TestApplyUpdatesDoesNotMoveTheRedisHeightPastSQL(t *testing.T) {
	env := newSQLTestEnv(t, 100)

	block1 := statedb.NewUpdateBatch()
	block1.Put("accounts", "a1", []byte(`{"balance":100}`), version.NewHeight(1, 0))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 0)))

	// The state rows of block 2 would be accepted; only its savepoint write fails.
	env.exec(t, `ALTER TABLE %s ADD CONSTRAINT savepoint_frozen CHECK (key <> '%s'::bytea) NOT VALID`, env.table("peer_lifecycle"), savePointKey)

	block2 := statedb.NewUpdateBatch()
	block2.Put("accounts", "a1", []byte(`{"balance":90}`), version.NewHeight(2, 0))
	require.Error(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 0)))

	require.Equal(t, []uint64{1}, env.redis.recordedHeights(), "Redis must not hold a height that SQL has not committed")
	require.Equal(t, version.NewHeight(1, 0), env.storedSavepoint(t))
	env.requireValue(t, "accounts", "a1", `{"balance":100}`, 1, 0)
}

func TestApplyUpdatesCreatesTheTableOfANewNamespaceOnce(t *testing.T) {
	// The first block of a namespace both writes and deletes keys in it. Its
	// table must be created once, not by two concurrent writers.
	for i := 0; i < 10; i++ {
		env := newSQLTestEnv(t, 100)
		block := statedb.NewUpdateBatch()
		block.Put("assets", "x1", []byte(`{"owner":"a1"}`), version.NewHeight(1, 0))
		block.Delete("assets", "x2", version.NewHeight(1, 1))
		require.NoError(t, env.db.ApplyUpdates(block, version.NewHeight(1, 1)))
		env.requireValue(t, "assets", "x1", `{"owner":"a1"}`, 1, 0)
	}
}

func TestConcurrentReadsOfANewNamespaceCreateItsTableOnce(t *testing.T) {
	// Endorsements read a namespace while blocks are committed to it. Reading a
	// namespace that has no table yet creates the table, so concurrent first
	// reads must not each try to create it.
	for i := 0; i < 5; i++ {
		env := newSQLTestEnv(t, 100)
		var wg sync.WaitGroup
		errs := make(chan error, 16)
		for g := 0; g < cap(errs); g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := env.db.GetState("fresh", "k")
				errs <- err
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			require.NoError(t, err)
		}
	}
}

func TestApplyUpdatesRetriesABlockTheDatabaseAskedToRetry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		sqlState string
		atCommit bool
	}{
		{name: "serialization failure", sqlState: "40001"},
		{name: "deadlock", sqlState: "40P01"},
		{name: "serialization failure at commit", sqlState: "40001", atCommit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newSQLTestEnv(t, 100)

			block1 := statedb.NewUpdateBatch()
			block1.Put("accounts", "a1", []byte(`{"balance":100}`), version.NewHeight(1, 0))
			require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 0)))

			inserts := env.failLifecycleWrites(t, 1, tc.sqlState, tc.atCommit)
			block2 := statedb.NewUpdateBatch()
			block2.Put("accounts", "a1", []byte(`{"balance":90}`), version.NewHeight(2, 0))
			require.NoError(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 0)))

			require.Equal(t, 2, inserts(), "the block is written twice: the failed attempt and the retry")
			env.requireValue(t, "accounts", "a1", `{"balance":90}`, 2, 0)
			require.Equal(t, version.NewHeight(2, 0), env.storedSavepoint(t))
			require.Equal(t, []uint64{1, 2}, env.redis.recordedHeights())
		})
	}
}

func TestApplyUpdatesStopsRetryingAfterThreeAttempts(t *testing.T) {
	env := newSQLTestEnv(t, 100)

	block1 := statedb.NewUpdateBatch()
	block1.Put("accounts", "a1", []byte(`{"balance":100}`), version.NewHeight(1, 0))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 0)))

	inserts := env.failLifecycleWrites(t, 100, "40001", false)
	block2 := statedb.NewUpdateBatch()
	block2.Put("accounts", "a1", []byte(`{"balance":90}`), version.NewHeight(2, 0))
	err := env.db.ApplyUpdates(block2, version.NewHeight(2, 0))

	require.ErrorContains(t, err, "simulated failure 40001")
	require.Equal(t, 3, inserts())
	require.Equal(t, []uint64{1}, env.redis.recordedHeights())
	require.Equal(t, version.NewHeight(1, 0), env.storedSavepoint(t))
	env.requireValue(t, "accounts", "a1", `{"balance":100}`, 1, 0)
}

func TestApplyUpdatesDoesNotRetryOtherErrors(t *testing.T) {
	env := newSQLTestEnv(t, 100)

	block1 := statedb.NewUpdateBatch()
	block1.Put("accounts", "a1", []byte(`{"balance":100}`), version.NewHeight(1, 0))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 0)))

	// 23514 is a check violation: running the block again cannot help.
	inserts := env.failLifecycleWrites(t, 100, "23514", false)
	block2 := statedb.NewUpdateBatch()
	block2.Put("accounts", "a1", []byte(`{"balance":90}`), version.NewHeight(2, 0))
	err := env.db.ApplyUpdates(block2, version.NewHeight(2, 0))

	require.ErrorContains(t, err, "simulated failure 23514")
	require.Equal(t, 1, inserts())
	env.requireValue(t, "accounts", "a1", `{"balance":100}`, 1, 0)
}

func TestApplyUpdatesUpdatesEveryColumnOfAnExistingRow(t *testing.T) {
	env := newSQLTestEnv(t, 100)
	env.createTable(t, "assets")
	env.exec(t, `ALTER TABLE %s ADD COLUMN status text`, env.table("assets"))

	block1 := statedb.NewUpdateBatch()
	block1.Put("assets", "x2", []byte(`{"status":"active"}`), version.NewHeight(1, 0))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 0)))

	// x1 sorts first and has no status; x2's status must still be updated.
	block2 := statedb.NewUpdateBatch()
	block2.Put("assets", "x1", []byte(`{"owner":"o"}`), version.NewHeight(2, 0))
	block2.Put("assets", "x2", []byte(`{"status":"frozen"}`), version.NewHeight(2, 1))
	require.NoError(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 1)))

	status := func(key string) *string {
		var value *string
		require.NoError(t, env.client.Raw(fmt.Sprintf(`SELECT status FROM %s WHERE key = ?`, env.table("assets")), encodeDataKey("assets", key)).Row().Scan(&value))
		return value
	}
	require.Equal(t, "frozen", *status("x2"))
	require.Nil(t, status("x1"))
}

func TestApplyUpdatesKeepsTheFieldsDecodedBeforeAJSONError(t *testing.T) {
	env := newSQLTestEnv(t, 100)
	env.createTable(t, "assets")
	env.exec(t, `ALTER TABLE %s ADD COLUMN status text`, env.table("assets"))

	// 1e400 does not fit a float64, so decoding stops with an error after
	// status has been decoded. status still fills its column, as before.
	block := statedb.NewUpdateBatch()
	block.Put("assets", "x1", []byte(`{"status":"active","big":1e400}`), version.NewHeight(1, 0))
	require.NoError(t, env.db.ApplyUpdates(block, version.NewHeight(1, 0)))

	var status string
	require.NoError(t, env.client.Raw(fmt.Sprintf(`SELECT status FROM %s WHERE key = ?`, env.table("assets")), encodeDataKey("assets", "x1")).Scan(&status).Error)
	require.Equal(t, "active", status)
}

func TestApplyUpdatesStoresAJSONNullValue(t *testing.T) {
	env := newSQLTestEnv(t, 100)

	block := statedb.NewUpdateBatch()
	block.Put("assets", "x1", []byte("null"), version.NewHeight(1, 0))
	require.NotPanics(t, func() {
		require.NoError(t, env.db.ApplyUpdates(block, version.NewHeight(1, 0)))
	})

	value, err := env.db.GetState("assets", "x1")
	require.NoError(t, err)
	require.Equal(t, "null", string(value.Value))
}

func TestApplyUpdatesForgetsDeletedLifecycleKeys(t *testing.T) {
	env := newSQLTestEnv(t, 100)

	block1 := statedb.NewUpdateBatch()
	block1.Put("_lifecycle", "namespaces/metadata/assets", []byte("v1"), version.NewHeight(1, 0))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 0)))
	value, err := env.db.GetState("_lifecycle", "namespaces/metadata/assets")
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), value.Value)

	block2 := statedb.NewUpdateBatch()
	block2.Delete("_lifecycle", "namespaces/metadata/assets", version.NewHeight(2, 0))
	require.NoError(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 0)))

	value, err = env.db.GetState("_lifecycle", "namespaces/metadata/assets")
	require.NoError(t, err)
	require.Nil(t, value, "a deleted lifecycle key must not be served from the cache")
}

func TestGetStateMultipleKeysReadsATableInOneQuery(t *testing.T) {
	env := newSQLTestEnv(t, 100)

	block := statedb.NewUpdateBatch()
	block.Put("accounts", "a1", []byte(`{"balance":10}`), version.NewHeight(1, 0))
	block.PutValAndMetadata("accounts", "a2", []byte(`{"balance":20}`), []byte("meta"), version.NewHeight(1, 1))
	block.Put("accounts", "a3", []byte(`{"balance":30}`), version.NewHeight(1, 2))
	block.Put("_lifecycle", "k1", []byte("v1"), version.NewHeight(1, 3))
	require.NoError(t, env.db.ApplyUpdates(block, version.NewHeight(1, 3)))

	keys := []string{"a3", "missing", "a1", "a3", "a2"}
	env.queries.Store(0)
	values, err := env.db.GetStateMultipleKeys("accounts", keys)
	require.NoError(t, err)
	require.Equal(t, int64(1), env.queries.Load(), "five keys of one table should take one query")

	require.Len(t, values, len(keys))
	for i, key := range keys {
		single, err := env.db.GetState("accounts", key)
		require.NoError(t, err)
		require.Equal(t, single, values[i], "key %q", key)
	}
	require.Nil(t, values[1])
	require.Equal(t, []byte("meta"), values[4].Metadata)

	// Lifecycle keys keep their cache: a cached key costs no query.
	env.queries.Store(0)
	lifecycle, err := env.db.GetStateMultipleKeys("_lifecycle", []string{"k1"})
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), lifecycle[0].Value)
	require.Zero(t, env.queries.Load(), "a cached key should take no query")

	lifecycle, err = env.db.GetStateMultipleKeys("_lifecycle", []string{"k1", "k2"})
	require.NoError(t, err)
	require.Equal(t, []byte("v1"), lifecycle[0].Value)
	require.Nil(t, lifecycle[1])
	require.Equal(t, int64(1), env.queries.Load(), "only the key missing from the cache should take a query")

	empty, err := env.db.GetStateMultipleKeys("accounts", nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestGetStateMultipleKeysSplitsLargeReadsByBatchSize(t *testing.T) {
	env := newSQLTestEnv(t, 2)

	block := statedb.NewUpdateBatch()
	keys := []string{}
	for i := 1; i <= 5; i++ {
		key := fmt.Sprintf("a%d", i)
		keys = append(keys, key)
		block.Put("accounts", key, []byte(fmt.Sprintf(`{"balance":%d}`, i)), version.NewHeight(1, uint64(i)))
	}
	require.NoError(t, env.db.ApplyUpdates(block, version.NewHeight(1, 5)))

	env.queries.Store(0)
	values, err := env.db.GetStateMultipleKeys("accounts", keys)
	require.NoError(t, err)
	require.Equal(t, int64(3), env.queries.Load(), "five keys with a batch size of two take three queries")
	for i, key := range keys {
		require.JSONEq(t, fmt.Sprintf(`{"balance":%d}`, i+1), string(values[i].Value), key)
		require.Equal(t, version.NewHeight(1, uint64(i+1)), values[i].Version, key)
	}
}

func TestApplyUpdatesClearsAColumnTheNewValueNoLongerHas(t *testing.T) {
	// db_value holds the whole value and the other columns mirror its fields,
	// so a field the new value lacks must not keep its old column value, even
	// when no row of the block carries that column.
	env := newSQLTestEnv(t, 100)
	env.createTable(t, "assets")
	env.exec(t, `ALTER TABLE %s ADD COLUMN status text`, env.table("assets"))

	block1 := statedb.NewUpdateBatch()
	block1.Put("assets", "x1", []byte(`{"status":"active"}`), version.NewHeight(1, 0))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 0)))

	block2 := statedb.NewUpdateBatch()
	block2.Put("assets", "x1", []byte(`{"owner":"o"}`), version.NewHeight(2, 0))
	require.NoError(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 0)))

	env.requireValue(t, "assets", "x1", `{"owner":"o"}`, 2, 0)
	require.Nil(t, env.status(t, "x1"))
}

func TestApplyUpdatesRewritesARowOfATableWithAGeneratedColumn(t *testing.T) {
	// ON CONFLICT may only set a generated column to its default, so the
	// clause must leave it out; the database recomputes it.
	env := newSQLTestEnv(t, 100)
	env.createTable(t, "assets")
	env.exec(t, `ALTER TABLE %s ADD COLUMN status text`, env.table("assets"))
	env.exec(t, `ALTER TABLE %s ADD COLUMN status_upper text GENERATED ALWAYS AS (upper(status)) STORED`, env.table("assets"))

	block1 := statedb.NewUpdateBatch()
	block1.Put("assets", "x1", []byte(`{"status":"active"}`), version.NewHeight(1, 0))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 0)))

	block2 := statedb.NewUpdateBatch()
	block2.Put("assets", "x1", []byte(`{"status":"frozen"}`), version.NewHeight(2, 0))
	require.NoError(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 0)))

	var upper string
	require.NoError(t, env.client.Raw(fmt.Sprintf(`SELECT status_upper FROM %s WHERE key = ?`, env.table("assets")), encodeDataKey("assets", "x1")).Row().Scan(&upper))
	require.Equal(t, "FROZEN", upper)
}

func TestApplyUpdatesKeepsEachRowsColumnsAcrossBatches(t *testing.T) {
	// A batch size of 1 writes each row in its own INSERT. The ON CONFLICT clause
	// names the columns of every row of the table in the block, so the write of x2
	// must not clear the status that the write of x1 just set.
	env := newSQLTestEnv(t, 1)
	env.createTable(t, "assets")
	env.exec(t, `ALTER TABLE %s ADD COLUMN status text`, env.table("assets"))

	block1 := statedb.NewUpdateBatch()
	block1.Put("assets", "x1", []byte(`{"status":"active"}`), version.NewHeight(1, 0))
	block1.Put("assets", "x2", []byte(`{"status":"active"}`), version.NewHeight(1, 1))
	block1.Put("assets", "x3", []byte(`{"status":"active"}`), version.NewHeight(1, 2))
	require.NoError(t, env.db.ApplyUpdates(block1, version.NewHeight(1, 2)))

	block2 := statedb.NewUpdateBatch()
	block2.Put("assets", "x1", []byte(`{"status":"frozen"}`), version.NewHeight(2, 0))
	block2.Put("assets", "x2", []byte(`{"owner":"o"}`), version.NewHeight(2, 1))
	require.NoError(t, env.db.ApplyUpdates(block2, version.NewHeight(2, 1)))

	require.Equal(t, "frozen", *env.status(t, "x1"))
	require.Nil(t, env.status(t, "x2"))
	require.Equal(t, "active", *env.status(t, "x3"))
}

func TestSetFillsColumnsFromTheJSONValue(t *testing.T) {
	env := newSQLTestEnv(t, 100)
	env.createTable(t, "assets")
	env.exec(t, `ALTER TABLE %s ADD COLUMN status text`, env.table("assets"))

	key := string(encodeDataKey("assets", "x1"))
	require.NoError(t, env.sqlSchema().Set(map[string]*statedb.VersionedValue{
		key: {Value: []byte(`{"status":"active","owner":"a1"}`), Version: version.NewHeight(3, 4)},
	}))

	env.requireValue(t, "assets", "x1", `{"status":"active","owner":"a1"}`, 3, 4)
	var status string
	require.NoError(t, env.client.Raw(fmt.Sprintf(`SELECT status FROM %s WHERE key = ?`, env.table("assets")), []byte(key)).Scan(&status).Error)
	require.Equal(t, "active", status)
}

// BenchmarkApplyUpdates commits blocks of 400 updates and 100 deletes spread
// over three tables, with the peer's default batch size of 100.
func BenchmarkApplyUpdates(b *testing.B) {
	env := newSQLTestEnv(b, 100)
	namespaces := []string{"accounts", "assets", "transfers"}
	for _, ns := range namespaces {
		env.createTable(b, ns)
	}
	block := func(blockNum uint64) *statedb.UpdateBatch {
		batch := statedb.NewUpdateBatch()
		for i := 0; i < 400; i++ {
			ns := namespaces[i%len(namespaces)]
			batch.Put(ns, fmt.Sprintf("k%d", i), []byte(fmt.Sprintf(`{"block":%d,"i":%d}`, blockNum, i)), version.NewHeight(blockNum, uint64(i)))
		}
		for i := 400; i < 500; i++ {
			batch.Delete(namespaces[i%len(namespaces)], fmt.Sprintf("k%d", i), version.NewHeight(blockNum, uint64(i)))
		}
		return batch
	}
	if err := env.db.ApplyUpdates(block(1), version.NewHeight(1, 499)); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		blockNum := uint64(n + 2)
		if err := env.db.ApplyUpdates(block(blockNum), version.NewHeight(blockNum, 499)); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkGetStateMultipleKeys reads 50 keys of a table that holds 10,000 rows.
func BenchmarkGetStateMultipleKeys(b *testing.B) {
	env := newSQLTestEnv(b, 100)
	batch := statedb.NewUpdateBatch()
	for i := 0; i < 10000; i++ {
		batch.Put("accounts", fmt.Sprintf("a%05d", i), []byte(fmt.Sprintf(`{"balance":%d}`, i)), version.NewHeight(1, uint64(i)))
	}
	if err := env.db.ApplyUpdates(batch, version.NewHeight(1, 9999)); err != nil {
		b.Fatal(err)
	}
	keys := make([]string, 50)
	for i := range keys {
		keys[i] = fmt.Sprintf("a%05d", i*197)
	}
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		if _, err := env.db.GetStateMultipleKeys("accounts", keys); err != nil {
			b.Fatal(err)
		}
	}
}
