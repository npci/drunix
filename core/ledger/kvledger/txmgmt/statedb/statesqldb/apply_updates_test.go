/*
Copyright National Payments Corporation of India. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statesqldb

import (
	"errors"
	"fmt"
	"testing"

	keyvaluedatabase "github.com/npci/drunix/common/keyValueDatabase"
	"github.com/npci/drunix/common/metrics/disabled"
	"github.com/npci/drunix/common/metrics/metricsfakes"
	"github.com/npci/drunix/core/ledger/internal/version"
	"github.com/npci/drunix/core/ledger/kvledger/txmgmt/statedb"
	"github.com/stretchr/testify/require"
)

// recordingSQL is a SqlSchema that keeps the block it is asked to write. The
// embedded interface is nil, so a call to any other method fails the test.
type recordingSQL struct {
	SqlSchema
	log      *callLog
	writeErr error
	writes   int
	upserts  map[string]*statedb.VersionedValue
	deletes  []string
}

func (s *recordingSQL) WriteBatch(upserts map[string]*statedb.VersionedValue, deletes []string) error {
	s.log.add("sql.WriteBatch")
	s.writes++
	if s.writeErr != nil {
		return s.writeErr
	}
	s.upserts = upserts
	s.deletes = deletes
	return nil
}

func newRecordingDB(metrics *Metrics) (*versionedDB, *recordingSQL, *recordingRedis, *callLog) {
	log := &callLog{}
	sql := &recordingSQL{log: log}
	redis := newRecordingRedis(log)
	return &versionedDB{
		chainName:    "mychannel",
		redisSchema:  redis,
		sqlSchema:    sql,
		metrics:      metrics,
		versionCache: newCache(),
	}, sql, redis, log
}

func TestApplyUpdatesWritesTheBlockToSQLOnceThenSetsTheRedisHeight(t *testing.T) {
	db, sql, redis, log := newRecordingDB(NewMetrics(&disabled.Provider{}))

	height := version.NewHeight(5, 2)
	batch := statedb.NewUpdateBatch()
	batch.Put("assets", "x1", []byte(`{"owner":"a1"}`), version.NewHeight(5, 0))
	batch.Delete("assets", "x2", version.NewHeight(5, 1))
	batch.Put("_lifecycle", "namespaces/fields/assets/Sequence", []byte{0x08, 0x01}, height)
	require.NoError(t, db.ApplyUpdates(batch, height))

	x1 := string(encodeDataKey("assets", "x1"))
	x2 := string(encodeDataKey("assets", "x2"))
	sequence := string(encodeDataKey("_lifecycle", "namespaces/fields/assets/Sequence"))

	require.Equal(t, []string{"sql.WriteBatch", "redis.SetHeight"}, log.list())
	require.Equal(t, map[string]*statedb.VersionedValue{
		x1:                          batch.Get("assets", "x1"),
		sequence:                    batch.Get("_lifecycle", "namespaces/fields/assets/Sequence"),
		savePointKey:                {Value: height.ToBytes(), Version: height},
		lastLifecycleBlockNumberKey: {Value: height.ToBytes(), Version: height},
	}, sql.upserts)
	require.Equal(t, []string{x2}, sql.deletes)
	require.Equal(t, []uint64{5}, redis.recordedHeights())
}

func TestApplyUpdatesLeavesRedisAloneWhenSQLFails(t *testing.T) {
	db, sql, redis, log := newRecordingDB(NewMetrics(&disabled.Provider{}))
	sql.writeErr = errors.New("connection reset")

	batch := statedb.NewUpdateBatch()
	batch.Put("assets", "x1", []byte(`{"owner":"a1"}`), version.NewHeight(6, 0))
	err := db.ApplyUpdates(batch, version.NewHeight(6, 0))

	require.EqualError(t, err, "connection reset")
	require.Equal(t, []string{"sql.WriteBatch"}, log.list())
	require.Empty(t, redis.recordedHeights())
}

func TestApplyUpdatesReturnsTheRedisHeightError(t *testing.T) {
	db, sql, redis, log := newRecordingDB(NewMetrics(&disabled.Provider{}))
	redis.setHeightErr = errors.New("redis unavailable")

	batch := statedb.NewUpdateBatch()
	batch.Put("assets", "x1", []byte(`{"owner":"a1"}`), version.NewHeight(7, 0))
	err := db.ApplyUpdates(batch, version.NewHeight(7, 0))

	require.EqualError(t, err, "redis unavailable")
	require.Equal(t, []string{"sql.WriteBatch", "redis.SetHeight"}, log.list())
	require.Equal(t, 1, sql.writes)
}

func TestApplyUpdatesWithoutAHeightWritesNoSavepoint(t *testing.T) {
	db, sql, _, log := newRecordingDB(NewMetrics(&disabled.Provider{}))

	batch := statedb.NewUpdateBatch()
	batch.Put("assets", "x1", []byte(`{"owner":"a1"}`), version.NewHeight(8, 0))
	require.NoError(t, db.ApplyUpdates(batch, nil))
	require.Equal(t, []string{"sql.WriteBatch"}, log.list())
	require.NotContains(t, sql.upserts, savePointKey)

	// An empty batch without a height has nothing to write.
	require.NoError(t, db.ApplyUpdates(statedb.NewUpdateBatch(), nil))
	require.Equal(t, 1, sql.writes)
}

func TestApplyUpdatesOnALitePeerWritesNothing(t *testing.T) {
	db, sql, _, log := newRecordingDB(NewMetrics(&disabled.Provider{}))
	db.litePeerEnabled = true

	batch := statedb.NewUpdateBatch()
	batch.Put("assets", "x1", []byte(`{"owner":"a1"}`), version.NewHeight(9, 0))
	require.NoError(t, db.ApplyUpdates(batch, version.NewHeight(9, 0)))
	require.Empty(t, log.list())
	require.Zero(t, sql.writes)
}

func TestApplyUpdatesRecordsAFailedWriteOnlyAsAFailure(t *testing.T) {
	for _, tc := range []struct {
		name     string
		writeErr error
		status   string
	}{
		{name: "success", status: "success"},
		{name: "failure", writeErr: errors.New("connection reset"), status: "fail"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counter := &metricsfakes.Counter{}
			counter.WithReturns(counter)
			histogram := &metricsfakes.Histogram{}
			histogram.WithReturns(histogram)
			db, sql, _, _ := newRecordingDB(&Metrics{DBCallSql: counter, DBCallTimeSQL: histogram})
			sql.writeErr = tc.writeErr

			batch := statedb.NewUpdateBatch()
			batch.Put("assets", "x1", []byte(`{"owner":"a1"}`), version.NewHeight(10, 0))
			batch.Delete("assets", "x2", version.NewHeight(10, 0))
			_ = db.ApplyUpdates(batch, version.NewHeight(10, 0))

			require.Equal(t, 2, counter.WithCallCount())
			require.Equal(t, []string{"method_name", "ApplyUpdates", "call_type", "Set", "status", tc.status}, counter.WithArgsForCall(0))
			require.Equal(t, []string{"method_name", "ApplyUpdates", "call_type", "Delete", "status", tc.status}, counter.WithArgsForCall(1))
			require.Equal(t, 2, counter.AddCallCount())
			require.Equal(t, 2, histogram.ObserveCallCount())
		})
	}
}

func TestApplyUpdatesWorksWithoutMetrics(t *testing.T) {
	db, sql, _, _ := newRecordingDB(nil)

	batch := statedb.NewUpdateBatch()
	batch.Put("assets", "x1", []byte(`{"owner":"a1"}`), version.NewHeight(11, 0))
	batch.Delete("assets", "x2", version.NewHeight(11, 0))
	require.NoError(t, db.ApplyUpdates(batch, version.NewHeight(11, 0)))

	sql.writeErr = errors.New("connection reset")
	require.Error(t, db.ApplyUpdates(batch, version.NewHeight(12, 0)))
}

func TestApplyUpdatesWritesCertificatesAsBefore(t *testing.T) {
	db, _, redis, log := newRecordingDB(NewMetrics(&disabled.Provider{}))
	key := "signcert_TestApplyUpdatesWritesCertificatesAsBefore"
	t.Cleanup(func() { keyvaluedatabase.CertCache.Delete(key) })

	batch := statedb.NewUpdateBatch()
	batch.Put("identities", key, []byte(`{"cert":"pem"}`), version.NewHeight(13, 0))
	require.NoError(t, db.ApplyUpdates(batch, version.NewHeight(13, 0)))

	// Certificates are still written before the SQL transaction, as before this change.
	require.Equal(t, []string{"redis.SetCert", "sql.WriteBatch", "redis.SetHeight"}, log.list())
	require.Equal(t, []byte(`{"cert":"pem"}`), redis.certs[key])
	cached, ok := keyvaluedatabase.CertCache.Load(key)
	require.True(t, ok)
	require.Equal(t, []byte(`{"cert":"pem"}`), cached)
}

type sqlStateError string

func (e sqlStateError) Error() string    { return "sqlstate " + string(e) }
func (e sqlStateError) SQLState() string { return string(e) }

func TestIsRetryableSQLError(t *testing.T) {
	require.True(t, isRetryableSQLError(sqlStateError("40001")), "serialization failure")
	require.True(t, isRetryableSQLError(sqlStateError("40P01")), "deadlock detected")
	require.True(t, isRetryableSQLError(fmt.Errorf("failed to write to t: %w", sqlStateError("40001"))), "wrapped")
	require.False(t, isRetryableSQLError(sqlStateError("23514")), "check violation")
	require.False(t, isRetryableSQLError(errors.New("connection reset")))
	require.False(t, isRetryableSQLError(nil))
}

func TestInBatches(t *testing.T) {
	require.Nil(t, inBatches([]int{}, 2))
	require.Equal(t, [][]int{{1, 2}, {3, 4}, {5}}, inBatches([]int{1, 2, 3, 4, 5}, 2))
	require.Equal(t, [][]int{{1, 2}}, inBatches([]int{1, 2}, 2))

	// A batch size below one falls back to the peer's default of 100.
	items := make([]int, 250)
	batches := inBatches(items, 0)
	require.Len(t, batches, 3)
	require.Len(t, batches[0], 100)
	require.Len(t, batches[1], 100)
	require.Len(t, batches[2], 50)
}

func TestUpsertClauseUpdatesEveryColumnOfTheRowsButTheKey(t *testing.T) {
	onConflict := upsertClause([]map[string]interface{}{
		{"key": []byte("a"), "block_number": 1, "colour": "red"},
		{"key": []byte("b"), "block_number": 1, "size": 7},
	}, nil)

	require.Equal(t, "key", onConflict.Columns[0].Name)
	require.False(t, onConflict.UpdateAll)
	var updated []string
	for _, assignment := range onConflict.DoUpdates {
		updated = append(updated, assignment.Column.Name)
	}
	require.Equal(t, []string{"block_number", "colour", "size"}, updated)
}

func TestUpsertClauseAlsoUpdatesTheTableColumnsTheRowsLack(t *testing.T) {
	onConflict := upsertClause([]map[string]interface{}{
		{"key": []byte("a"), "block_number": 1, "colour": "red"},
	}, []string{"block_number", "colour", "status"})

	var updated []string
	for _, assignment := range onConflict.DoUpdates {
		updated = append(updated, assignment.Column.Name)
	}
	require.Equal(t, []string{"block_number", "colour", "status"}, updated)
}

func TestUpsertClauseNeverBecomesDoNothing(t *testing.T) {
	onConflict := upsertClause([]map[string]interface{}{{"key": []byte("a")}}, nil)

	require.Len(t, onConflict.DoUpdates, 1)
	require.Equal(t, "key", onConflict.DoUpdates[0].Column.Name)
}

func TestWriteBatchWithNothingToWriteDoesNotTouchTheDatabase(t *testing.T) {
	// The schema has no database client, so any query would panic.
	schema := &sqlSchema{}

	require.NoError(t, schema.WriteBatch(nil, nil))
	require.NoError(t, schema.WriteBatch(map[string]*statedb.VersionedValue{}, []string{}))
}
