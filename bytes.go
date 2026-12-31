//go:build !appengine
// +build !appengine

package bigcache

// Returned keys can outlive both the caller's stack and a queue slot.
// Converting directly keeps the data pointer visible to escape analysis.
func bytesToString(b []byte) string { return string(b) }
