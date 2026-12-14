/*
Copyright National Payments Corporation of India. All Rights Reserved.
 
SPDX-License-Identifier: Apache-2.0
*/


package statesqldb

import (
	"bytes"
	"strings"
	"sync"
	"time"

	"github.com/npci/drunix/common/flogging"
	keyvaluedatabase "github.com/npci/drunix/common/keyValueDatabase"
	"github.com/npci/drunix/common/metrics"
	"github.com/npci/drunix/core/ledger"
	"github.com/npci/drunix/core/ledger/internal/version"
	"github.com/npci/drunix/core/ledger/kvledger/txmgmt/statedb"
)

var (
	logger                      = flogging.MustGetLogger("sqldb")
	sqlDbMetrics                *Metrics
	dataKeyPrefix               = []byte{'d'}
	nsKeySep                    = []byte{0x00}
	savePointKey                = "s"
	configEnvBytes              = string(encodeDataKey("", "CHANNEL_CONFIG_ENV_BYTES"))
	lastLifecycleBlockNumberKey = string(encodeDataKey("", "LAST_LIFECYCLE_BLOCK_NUMBER"))
)

func NewVersionedDBProvider(config *ledger.SqlDbConfig, metricsProvider metrics.Provider, sysNamespaces []string) (*VersionedDBProvider, error) {

	logger.Info("NewVersionedDBProvider : STATE SQL DB")

	sqlClient, err := newSqlClient(config)
	if err != nil {
		return nil, err
	}

	keyValueDBConn, err := keyvaluedatabase.GetKeyValueDBConnection()
	if err != nil {
		return nil, err
	}

	return &VersionedDBProvider{
		conf: config,
		client: &redisClient{
			Client:        keyValueDBConn.Client,
			ReplicaClient: keyValueDBConn.ReplicaClient,
		},
		sqlClient: sqlClient,
		databases: make(map[string]*versionedDB),
		metrics:   metricsProvider,
	}, nil
}

type VersionedDBProvider struct {
	conf      *ledger.SqlDbConfig
	client    *redisClient
	sqlClient SqlClient
	databases map[string]*versionedDB
	mux       sync.Mutex
	metrics   metrics.Provider
}

func (provider *VersionedDBProvider) GetDBHandle(dbName string, nsProvider statedb.NamespaceProvider) (statedb.VersionedDB, error) {
	provider.mux.Lock()
	defer provider.mux.Unlock()
	vdb := provider.databases[dbName]
	if vdb != nil {
		// DRUNIX : if the db alreay exists clear the cache
		vdb.sqlSchema.ClearCache()
		return vdb, nil
	}

	var err error
	vdb, err = provider.newVersionedDB(
		dbName,
		nsProvider,
		provider.metrics,
	)
	if err != nil {
		return nil, err
	}
	provider.databases[dbName] = vdb

	return vdb, nil
}

// To create newVersionedDB instance
func (provider *VersionedDBProvider) newVersionedDB(dbName string, nsProvider statedb.NamespaceProvider, metricsProvider metrics.Provider) (*versionedDB, error) {

	// DRUNIX TODO:
	// Remove lifecycle segregation based on peer ID.
	sqlSchema, err := provider.sqlClient.NewSchema(dbName, "peer", provider.conf.LitePeerEnabled)
	if err != nil {
		logger.Errorf("failed to initialize sql schema Error : %+v", err)
		return nil, err
	}

	/*
		DRUNIX
		Fixes the issue with multichannel, which registers the same metrics multiple times
		TODO :- segregate the matrics at channel level
	*/
	if metricsProvider != nil {
		registerMetricsOnce.Do(func() {
			sqlDbMetrics = NewMetrics(metricsProvider)
		})
	}

	return &versionedDB{
		redisSchema:     provider.client.NewSchema(dbName, provider.conf.PeerId),
		sqlSchema:       sqlSchema,
		chainName:       dbName,
		metrics:         sqlDbMetrics,
		versionCache:    newCache(),
		litePeerEnabled: provider.conf.LitePeerEnabled,
	}, nil
}
func (provider *VersionedDBProvider) ImportFromSnapshot(
	dbName string,
	savepoint *version.Height,
	itr statedb.FullScanIterator,
) error {

	db, err := provider.newVersionedDB(dbName, nil, nil)
	if err != nil {
		return err
	}

	data := make(map[string]*statedb.VersionedValue)
	for {
		versionedKV, err := itr.Next()
		if err != nil {
			return err
		}
		if versionedKV == nil {
			break
		}

		key := encodeDataKey(versionedKV.Namespace, versionedKV.Key)

		data[string(key)] = versionedKV.VersionedValue
	}

	data[savePointKey] = &statedb.VersionedValue{Value: savepoint.ToBytes(), Version: &version.Height{BlockNum: savepoint.BlockNum, TxNum: 0}}

	if err := db.sqlSchema.Set(data); err != nil {
		logger.Errorf("failed to set keys in sql : %v", err)
		return err
	}

	if err := db.redisSchema.SetHeight(savepoint.BlockNum); err != nil {
		logger.Errorf("failed to zset height : %+v", err)
		return err
	}

	return nil
}
func (provider *VersionedDBProvider) BytesKeySupported() bool {
	return false
}

/*
DRUNIX: This function is there to satisfy the interface method impl
*/
func (provider *VersionedDBProvider) Close() {}
func (provider *VersionedDBProvider) Drop(dbName string) error {
	return nil
}

type versionedDB struct {
	chainName       string // The name of the chain/channel.
	mux             sync.RWMutex
	redisSchema     RedisSchema
	sqlSchema       SqlSchema
	metrics         *Metrics
	versionCache    Cache
	litePeerEnabled bool
}

func (db *versionedDB) GetState(namespace string, key string) (*statedb.VersionedValue, error) {

	encodedDataKey := string(encodeDataKey(namespace, key))

	//TODO :- add metrices
	return db.sqlSchema.Get(encodedDataKey)
}
func (db *versionedDB) GetVersion(namespace string, key string) (*version.Height, error) {

	if height, found := db.GetCachedVersion(namespace, key); found {
		return height, nil
	}

	versionedValue, err := db.GetState(namespace, key)
	if err != nil {
		return nil, err
	}
	if versionedValue == nil {
		return nil, nil
	}
	return versionedValue.Version, nil
}

func (db *versionedDB) GetStateMultipleKeys(namespace string, keys []string) ([]*statedb.VersionedValue, error) {
	values := make([]*statedb.VersionedValue, len(keys))
	for index, key := range keys {
		value, err := db.GetState(namespace, key)
		if err != nil {
			return nil, err
		}
		values[index] = value
	}
	return values, nil
}

func (db *versionedDB) GetStateRangeScanIterator(namespace string, startKey string, endKey string) (statedb.ResultsIterator, error) {
	return db.GetStateRangeScanIteratorWithPagination(namespace, startKey, endKey, 0)
}

// GetStateRangeScanIteratorWithPagination returns the keys of namespace with
// startKey <= key < endKey in byte order. An empty endKey means the end of the
// namespace. A pageSize of 0 or less means no limit; otherwise at most pageSize
// keys are returned and GetBookmarkAndClose gives the key to start the next
// page from.
func (db *versionedDB) GetStateRangeScanIteratorWithPagination(namespace string, startKey string, endKey string, pageSize int32) (statedb.QueryResultsIterator, error) {

	if bytes.Equal([]byte(startKey), []byte{'\x01'}) {
		startKey = ""
	}

	lower, upper := namespaceBounds(namespace, startKey, endKey)
	fetch := func(from []byte, afterFrom bool, limit int) ([]DBValue, error) {
		return db.sqlSchema.ScanRange(namespace, from, upper, afterFrom, limit)
	}
	return newKeysetIterator(namespace, lower, int(pageSize), fetch), nil
}

// ExecuteQuery returns every key of namespace whose value matches the selector
// of query.
func (db *versionedDB) ExecuteQuery(namespace, query string) (statedb.ResultsIterator, error) {
	return db.ExecuteQueryWithPagination(namespace, query, "", 0)
}

// ExecuteQueryWithPagination returns the keys of namespace whose value matches
// the selector of query, in key order, starting at the key given by bookmark.
// A pageSize of 0 or less means no limit.
func (db *versionedDB) ExecuteQueryWithPagination(namespace, query, bookmark string, pageSize int32) (statedb.QueryResultsIterator, error) {
	lower, upper := namespaceBounds(namespace, bookmark, "")
	fetch := func(from []byte, afterFrom bool, limit int) ([]DBValue, error) {
		return db.sqlSchema.ScanQuery(namespace, query, from, upper, afterFrom, limit)
	}
	return newKeysetIterator(namespace, lower, int(pageSize), fetch), nil
}

func (db *versionedDB) ApplyUpdates(batch *statedb.UpdateBatch, height *version.Height) error {
	// DRUNIX : if litepeer enabled don't write to state database
	if db.litePeerEnabled {
		return nil
	}
	isLifecycleUpdate := false
	deleteData := []string{}
	updateData := make(map[string]*statedb.VersionedValue, 0)

	if len(batch.SchemaUpdates) != 0 {
		err := db.sqlSchema.Exec(batch.SchemaUpdates)
		if err != nil {
			logger.Errorf("Error in executing the schemas. err:%+v\n", err)
			return err
		}
	}

	namespaces := batch.GetUpdatedNamespaces()
	for _, ns := range namespaces {
		if db.IsLifecycleKeys(ns) {
			isLifecycleUpdate = true
		}
		updates := batch.GetUpdates(ns)
		for key, value := range updates {

			// DRUNIX TODO
			if db.IsCertKey(key) {
				keyvaluedatabase.CertCache.Store(key, value.Value)
				err := db.redisSchema.SetCert(key, value.Value)
				if err != nil {
					logger.Errorf("Error in setting cert. err: %v", err)
				}
			}

			encodedKey := string(encodeDataKey(ns, key))
			if value.Value != nil {
				updateData[encodedKey] = value
			} else {
				deleteData = append(deleteData, encodedKey)
			}
		}
	}

	errChan := make(chan error, 2)
	wg := sync.WaitGroup{}

	if len(updateData) > 0 {
		wg.Add(1)
		go func() {
			startTime := time.Now()
			err := db.sqlSchema.Set(updateData)
			if err != nil {
				db.metrics.DBCallSql.With("method_name", "ApplyUpdates", "call_type", "Set", "status", "fail").Add(1)
				db.metrics.DBCallTimeSQL.With("method_name", "ApplyUpdates", "call_type", "Set", "status", "fail").Observe(time.Since(startTime).Seconds())
				logger.Errorf("Error in batch sql write. err:%+v", err)
			}
			db.metrics.DBCallSql.With("method_name", "ApplyUpdates", "call_type", "Set", "status", "success").Add(1)
			db.metrics.DBCallTimeSQL.With("method_name", "ApplyUpdates", "call_type", "Set", "status", "success").Observe(time.Since(startTime).Seconds())
			errChan <- err
			wg.Done()
		}()
	}

	if len(deleteData) > 0 {
		wg.Add(1)
		go func() {
			startTime := time.Now()
			err := db.sqlSchema.Delete(deleteData)
			if err != nil {
				db.metrics.DBCallSql.With("method_name", "ApplyUpdates", "call_type", "Delete", "status", "fail").Add(1)
				db.metrics.DBCallTimeSQL.With("method_name", "ApplyUpdates", "call_type", "Delete", "status", "fail").Observe(time.Since(startTime).Seconds())
				logger.Errorf("Error in batch sql delete. err:%+v", err)
			}
			db.metrics.DBCallSql.With("method_name", "ApplyUpdates", "call_type", "Delete", "status", "success").Add(1)
			db.metrics.DBCallTimeSQL.With("method_name", "ApplyUpdates", "call_type", "Delete", "status", "success").Observe(time.Since(startTime).Seconds())
			errChan <- err
			wg.Done()
		}()
	}

	/*
		DRUNIX
		Added a waitgroup to wait to complete the sql writes before closing the error channel
	*/
	wg.Wait()
	close(errChan)

	for err := range errChan {
		if err != nil {
			return err
		}
	}

	if height != nil {
		/*
			DRUNIX
			To set the height in redis, to maintain the block height to purge orphan transactions
			only committing peers need to set height
		*/
		if !db.litePeerEnabled {
			if err := db.redisSchema.SetHeight(height.BlockNum); err != nil {
				logger.Errorf("failed to zset height : %+v", err)
				return err
			}
		}

		data := map[string]*statedb.VersionedValue{
			savePointKey: {Value: height.ToBytes(), Version: height},
		}

		if isLifecycleUpdate {
			data[lastLifecycleBlockNumberKey] = &statedb.VersionedValue{Value: height.ToBytes(), Version: height}
		}

		if err := db.sqlSchema.Set(data); err != nil {
			logger.Errorf("failed to set world state savepoint : %+v", err)
			return err
		}
	}
	return nil
}
func (db *versionedDB) GetLatestSavePoint() (*version.Height, error) {
	startTime := time.Now()
	versionedValue, err := db.sqlSchema.Get(savePointKey)
	if err != nil {
		db.metrics.DBCallSql.With("method_name", "GetLatestSavePoint", "call_type", "GetLifecycleKeys", "status", "fail").Add(1)
		db.metrics.DBCallTimeSQL.With("method_name", "GetLatestSavePoint", "call_type", "GetLifecycleKeys", "status", "fail").Observe(time.Since(startTime).Seconds())
		return nil, err
	}
	db.metrics.DBCallSql.With("method_name", "GetLatestSavePoint", "call_type", "GetLifecycleKeys", "status", "success").Add(1)
	db.metrics.DBCallTimeSQL.With("method_name", "GetLatestSavePoint", "call_type", "GetLifecycleKeys", "status", "success").Observe(time.Since(startTime).Seconds())
	if versionedValue == nil {
		return nil, nil
	}
	version, _, err := version.NewHeightFromBytes(versionedValue.Value)
	if err != nil {
		return nil, err
	}
	logger.Infof("GetLatestSavePoint BlockNo : %d, TxnNo : %d\n", version.BlockNum, version.TxNum)

	/*
		DRUNIX
		Since lite peers neither consume blocks nor commit to the ledger,
		they rely on the savepoint from the committing peer. This causes the statedb savepoint
		to always be ahead of the block store. To stabilize lite peers, align the savepoint with the block store.
	*/
	if db.litePeerEnabled {
		version.BlockNum = 0
		version.TxNum = 0
	}

	return version, nil
}

/*
DRUNIX: This function is there to satisfy the interface method impl
*/
func (db *versionedDB) ValidateKeyValue(key string, value []byte) error { return nil }

/*
DRUNIX: This function is there to satisfy the interface method impl
*/
func (db *versionedDB) BytesKeySupported() bool { return false }

/*
DRUNIX: This function is there to satisfy the interface method impl
*/
func (db *versionedDB) GetFullScanIterator(skipNamespace func(string) bool) (statedb.FullScanIterator, error) {
	return db.sqlSchema.NewFullDBScanner(skipNamespace)
}

/*
DRUNIX: This function is there to satisfy the interface method impl
*/
func (db *versionedDB) Open() error { return nil }

/*
DRUNIX: This function is there to satisfy the interface method impl
*/
func (db *versionedDB) Close() {}

func (db *versionedDB) IsLifecycleKeys(namespace string) bool {
	nss := strings.Split(namespace, "$$")
	if len(nss) > 0 {
		if nss[0] == "_lifecycle" || nss[0] == "" {
			return true
		}
	}
	return false
}

func (db *versionedDB) IsCertKey(key string) bool {
	return strings.Contains(key, "signcert_")
}

// iteratorFetchSize is how many rows an iterator reads from the database at a
// time.
const iteratorFetchSize = 100

// keysetFetch reads up to limit rows in key order, starting at from (after
// from when afterFrom is set).
type keysetFetch func(from []byte, afterFrom bool, limit int) ([]DBValue, error)

// keysetIterator serves range scans and rich queries. It pages through the
// table by key (WHERE key > last key read ORDER BY key) instead of by OFFSET,
// so each batch is one index range read and rows cannot be skipped or repeated
// between batches.
type keysetIterator struct {
	namespace string
	pageSize  int // 0 or less: no limit
	returned  int
	fetch     keysetFetch
	from      []byte
	afterFrom bool
	buffered  []DBValue
	exhausted bool
}

func newKeysetIterator(namespace string, from []byte, pageSize int, fetch keysetFetch) *keysetIterator {
	return &keysetIterator{
		namespace: namespace,
		pageSize:  pageSize,
		fetch:     fetch,
		from:      from,
	}
}

// peek returns the next row without consuming it, or nil at the end.
func (it *keysetIterator) peek() (*DBValue, error) {
	if len(it.buffered) == 0 {
		if it.exhausted {
			return nil, nil
		}
		rows, err := it.fetch(it.from, it.afterFrom, iteratorFetchSize)
		if err != nil {
			return nil, err
		}
		if len(rows) < iteratorFetchSize {
			it.exhausted = true
		}
		if len(rows) == 0 {
			return nil, nil
		}
		it.buffered = rows
		it.from = rows[len(rows)-1].Key
		it.afterFrom = true
	}
	return &it.buffered[0], nil
}

func (it *keysetIterator) Next() (*statedb.VersionedKV, error) {
	if it.pageSize > 0 && it.returned >= it.pageSize {
		return nil, nil
	}

	row, err := it.peek()
	if err != nil || row == nil {
		return nil, err
	}
	it.buffered = it.buffered[1:]
	it.returned++

	_, key := decodeDataKey(row.Key)
	return &statedb.VersionedKV{
		CompositeKey: &statedb.CompositeKey{
			Namespace: it.namespace,
			Key:       key,
		},
		VersionedValue: &statedb.VersionedValue{
			Version: &version.Height{
				BlockNum: row.BlockNumber,
				TxNum:    row.TransactionNumber,
			},
			Value:    row.DBValue,
			Metadata: row.DBMetadata,
		},
	}, nil
}

func (it *keysetIterator) Close() {
	it.buffered = nil
}

// GetBookmarkAndClose returns the key of the first row not yet returned, which
// is where the next page starts, or "" when there are no more rows.
func (it *keysetIterator) GetBookmarkAndClose() string {
	defer it.Close()

	row, err := it.peek()
	if err != nil {
		logger.Errorf("GetBookmarkAndClose: error reading the next key of namespace %s: %+v", it.namespace, err)
		return ""
	}
	if row == nil {
		return ""
	}
	_, key := decodeDataKey(row.Key)
	return key
}

func (db *versionedDB) LoadCommittedVersions(keys []*statedb.CompositeKey) error {
	versions, err := db.sqlSchema.GetVersions(keys)
	if err != nil {
		return err
	}
	db.versionCache.Store(versions)
	return nil
}

func (db *versionedDB) GetCachedVersion(namespace, key string) (*version.Height, bool) {
	return db.versionCache.Load(statedb.CompositeKey{
		Namespace: namespace,
		Key:       key,
	})
}

func (db *versionedDB) ClearCachedVersions() {
	db.versionCache.Clear()
}
