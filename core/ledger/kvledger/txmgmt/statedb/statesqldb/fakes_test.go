/*
Copyright National Payments Corporation of India. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statesqldb

import "sync"

// callLog records, in order, the writes a test double receives, so a test can
// check that SQL is committed before Redis is touched.
type callLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *callLog) add(call string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, call)
}

func (l *callLog) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.calls...)
}

// recordingRedis is a RedisSchema that keeps what it is asked to write.
type recordingRedis struct {
	log          *callLog
	mu           sync.Mutex
	heights      []uint64
	certs        map[string][]byte
	setHeightErr error
}

func newRecordingRedis(log *callLog) *recordingRedis {
	return &recordingRedis{log: log, certs: map[string][]byte{}}
}

func (r *recordingRedis) SetCert(key string, value []byte) error {
	r.log.add("redis.SetCert")
	r.mu.Lock()
	defer r.mu.Unlock()
	r.certs[key] = value
	return nil
}

func (r *recordingRedis) SetHeight(height uint64) error {
	r.log.add("redis.SetHeight")
	if r.setHeightErr != nil {
		return r.setHeightErr
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.heights = append(r.heights, height)
	return nil
}

func (r *recordingRedis) recordedHeights() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint64(nil), r.heights...)
}
