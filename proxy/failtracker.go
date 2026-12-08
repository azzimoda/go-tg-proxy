package proxy

import (
	"sync"
	"time"
)

// FailTracker records proxies that repeatedly failed at runtime and remembers
// which one the bot currently runs on (set by the bot builder). Bans expire
// lazily: a proxy banned now is considered banned until now+cooldown.
type FailTracker struct {
	mu       sync.Mutex
	active   string
	banned   map[string]time.Time
	cooldown time.Duration
}

// NewFailTracker returns a FailTracker whose bans last for cooldown.
func NewFailTracker(cooldown time.Duration) *FailTracker {
	if cooldown <= 0 {
		cooldown = 5 * time.Minute
	}
	return &FailTracker{
		banned:   make(map[string]time.Time),
		cooldown: cooldown,
	}
}

// SetActive remembers the proxy the bot is currently built with.
func (f *FailTracker) SetActive(proxyAddr string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.active = proxyAddr
}

// Active returns the proxy the bot is currently built with.
func (f *FailTracker) Active() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.active
}

// Ban marks proxy as failed for the cooldown period and returns whether it was
// not already banned.
func (f *FailTracker) Ban(proxyAddr string) bool {
	if proxyAddr == "" {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if until, ok := f.banned[proxyAddr]; ok && time.Now().Before(until) {
		return false
	}
	f.banned[proxyAddr] = time.Now().Add(f.cooldown)
	return true
}

// IsBanned reports whether proxy is currently banned.
func (f *FailTracker) IsBanned(proxyAddr string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	until, ok := f.banned[proxyAddr]
	if !ok {
		return false
	}
	if time.Now().Before(until) {
		return true
	}
	delete(f.banned, proxyAddr)
	return false
}

// Reset removes a ban and forgets the active proxy.
func (f *FailTracker) Reset(proxyAddr string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.active == proxyAddr {
		f.active = ""
	}
	delete(f.banned, proxyAddr)
}
