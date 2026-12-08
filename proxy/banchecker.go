package proxy

import (
	"context"
	"time"
)

// BanChecker wraps a proxy.Checker and treats proxies remembered by the tracker
// as unavailable, so FirstAvailable, pool revalidation and pool top-ups all
// skip them without touching the proxy.Service internals.
type BanChecker struct {
	Checker Checker
	Tracker *FailTracker
}

// CheckLatency reports the proxy as unavailable while it is banned and
// otherwise delegates to the wrapped checker.
func (c BanChecker) CheckLatency(ctx context.Context, proxyAddr string) (time.Duration, error) {
	if c.Tracker != nil && c.Tracker.IsBanned(proxyAddr) {
		return 0, ErrProxyUnavailable
	}
	return c.Checker.CheckLatency(ctx, proxyAddr)
}
