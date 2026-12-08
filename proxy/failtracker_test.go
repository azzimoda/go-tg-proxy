package proxy

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestFailTrackerBanAndExpiry(t *testing.T) {
	tracker := NewFailTracker(50 * time.Millisecond)
	addr := "169.58.97.115:1080"

	if tracker.IsBanned(addr) {
		t.Fatalf("fresh tracker must not ban %s", addr)
	}
	if !tracker.Ban(addr) {
		t.Fatalf("first ban must report a new ban")
	}
	if tracker.Ban(addr) {
		t.Fatalf("redundant ban must not report a new one")
	}
	if !tracker.IsBanned(addr) {
		t.Fatalf("%s must be banned", addr)
	}

	time.Sleep(60 * time.Millisecond)
	if tracker.IsBanned(addr) {
		t.Fatalf("ban must expire after cooldown")
	}
}

func TestFailTrackerReset(t *testing.T) {
	tracker := NewFailTracker(time.Minute)
	tracker.SetActive("1.2.3.4:1080")
	tracker.Ban("1.2.3.4:1080")
	if tracker.Active() != "1.2.3.4:1080" {
		t.Fatalf("active proxy not recorded")
	}
	tracker.Reset("1.2.3.4:1080")
	if tracker.IsBanned("1.2.3.4:1080") {
		t.Fatalf("reset must remove the ban")
	}
	if tracker.Active() != "" {
		t.Fatalf("reset must clear the active proxy")
	}
}

type fakeChecker struct {
	latency time.Duration
	err     error
}

func (c fakeChecker) CheckLatency(context.Context, string) (time.Duration, error) {
	return c.latency, c.err
}

func TestBanCheckerBlocksBanned(t *testing.T) {
	tracker := NewFailTracker(time.Minute)
	tracker.Ban("169.58.97.115:1080")

	checker := BanChecker{Checker: fakeChecker{latency: time.Millisecond}, Tracker: tracker}
	_, err := checker.CheckLatency(context.Background(), "169.58.97.115:1080")
	if !errors.Is(err, ErrProxyUnavailable) {
		t.Fatalf("banned proxy must be reported unavailable, got %v", err)
	}
}

func TestBanCheckerDelegates(t *testing.T) {
	tracker := NewFailTracker(time.Minute)

	checker := BanChecker{Checker: fakeChecker{latency: 5 * time.Millisecond, err: errors.New("inner failure")}, Tracker: tracker}
	_, err := checker.CheckLatency(context.Background(), "10.0.0.1:1080")
	if err == nil || err.Error() != "inner failure" {
		t.Fatalf("live proxy must be delegated to the inner checker, got %v", err)
	}
}

func TestBanCheckerNilTracker(t *testing.T) {
	checker := BanChecker{Checker: fakeChecker{latency: 5 * time.Millisecond}, Tracker: nil}
	if lat, err := checker.CheckLatency(context.Background(), "10.0.0.1:1080"); err != nil || lat != 5*time.Millisecond {
		t.Fatalf("nil tracker must not affect checks, got %v %v", lat, err)
	}
}

func TestServiceBanMethods(t *testing.T) {
	svc := NewService(nilSourceForTest{}, WithBanCooldown(50*time.Millisecond))
	addr := "1.2.3.4:1080"
	if svc.IsBanned(addr) {
		t.Fatal("fresh service must not ban")
	}
	if !svc.Ban(addr) {
		t.Fatal("first ban must report new")
	}
	if svc.Ban(addr) {
		t.Fatal("redundant ban must not report new")
	}
	if !svc.IsBanned(addr) {
		t.Fatal("must be banned")
	}
	svc.SetActive(addr)
	if svc.Active() != addr {
		t.Fatal("active not recorded")
	}
	svc.Reset(addr)
	if svc.IsBanned(addr) {
		t.Fatal("reset must remove ban")
	}
	if svc.Active() != "" {
		t.Fatal("reset must clear active")
	}
}

// nilSourceForTest is a minimal Source for tests that don't fetch proxies.
type nilSourceForTest struct{}

func (nilSourceForTest) Fetch(ctx context.Context) ([]string, error) { return nil, nil }
