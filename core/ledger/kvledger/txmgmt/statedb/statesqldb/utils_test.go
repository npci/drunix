/*
Copyright National Payments Corporation of India. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package statesqldb

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecodeDataKey(t *testing.T) {
	for _, c := range []struct {
		ns, key string
	}{
		{"cc", "asset1"},
		{"dcc", "d"},
		{"cc", ""},
		{"cc", "\x00composite\x00key\x00"},
		{"", "CHANNEL_CONFIG_ENV_BYTES"},
	} {
		ns, key := decodeDataKey(encodeDataKey(c.ns, c.key))
		require.Equal(t, c.ns, ns)
		require.Equal(t, c.key, key)
	}

	// Malformed input decodes without panicking.
	for _, input := range [][]byte{nil, {}, []byte("d"), []byte("s"), []byte("dcc")} {
		require.NotPanics(t, func() { decodeDataKey(input) }, "%q", input)
	}
	ns, key := decodeDataKey([]byte("dcc"))
	require.Equal(t, "cc", ns)
	require.Equal(t, "", key)
}

func TestNamespaceBounds(t *testing.T) {
	lower, upper := namespaceBounds("cc", "a", "b")
	require.Equal(t, encodeDataKey("cc", "a"), lower)
	require.Equal(t, encodeDataKey("cc", "b"), upper)

	// An empty end key covers every key of the namespace and nothing of a
	// namespace that extends its name.
	lower, upper = namespaceBounds("cc", "", "")
	require.Equal(t, encodeDataKey("cc", ""), lower)
	for _, key := range []string{"", "a", "\xff\xff\xff\xff"} {
		encoded := encodeDataKey("cc", key)
		require.True(t, bytes.Compare(encoded, lower) >= 0 && bytes.Compare(encoded, upper) < 0, "%q", key)
	}
	for _, other := range [][]byte{encodeDataKey("cc2", ""), encodeDataKey("cd", ""), encodeDataKey("c", "z")} {
		inside := bytes.Compare(other, lower) >= 0 && bytes.Compare(other, upper) < 0
		require.False(t, inside, "%q", other)
	}
}
