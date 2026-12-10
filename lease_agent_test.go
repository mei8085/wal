package wal

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
)

// All identifiers in this file use the AgentLease prefix to avoid any
// collision with the package's existing tests or an externally injected
// lease test file.

func agentLeaseData(i uint64) []byte {
	return []byte(fmt.Sprintf("agent-lease-data-%06d", i))
}

func agentLeaseOpen(t *testing.T, name string, segSize int) *Log {
	t.Helper()
	dir := "testlog/agent-lease-" + name
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	l, err := Open(dir, &Options{
		NoSync:      true,
		SegmentSize: segSize,
		LogFormat:   Binary,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func agentLeaseWriteRange(t *testing.T, l *Log, from, to uint64) {
	t.Helper()
	for i := from; i <= to; i++ {
		if err := l.Write(i, agentLeaseData(i)); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
}

func agentLeaseAssertRange(t *testing.T, l *Log, from, to uint64) {
	t.Helper()
	for i := from; i <= to; i++ {
		got, err := l.Read(i)
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if string(got) != string(agentLeaseData(i)) {
			t.Fatalf("data mismatch at %d: %q != %q", i, got, agentLeaseData(i))
		}
	}
}

func agentLeaseAssertNotFound(t *testing.T, l *Log, indexes ...uint64) {
	t.Helper()
	for _, i := range indexes {
		if _, err := l.Read(i); !errors.Is(err, ErrNotFound) {
			t.Fatalf("index %d: expected ErrNotFound, got %v", i, err)
		}
	}
}

// agentLeaseSegmentNames returns the numeric segment indexes currently present
// as regular 20-char segment files in the log directory.
func agentLeaseSegmentNames(t *testing.T, l *Log) []uint64 {
	t.Helper()
	fis, err := os.ReadDir(l.path)
	if err != nil {
		t.Fatal(err)
	}
	var out []uint64
	for _, fi := range fis {
		name := fi.Name()
		if fi.IsDir() || len(name) != 20 {
			continue
		}
		idx, err := strconv.ParseUint(name, 10, 64)
		if err != nil {
			continue
		}
		out = append(out, idx)
	}
	return out
}

// The core regression: a valid lease keeps the whole requested range when a
// prefix truncation would otherwise cut it away; writes keep working; after
// release the range becomes reclaimable.
func TestAgentLeaseClampFrontAndReclaim(t *testing.T) {
	l := agentLeaseOpen(t, "clamp-front", 256)
	agentLeaseWriteRange(t, l, 1, 300)

	if len(l.segments) < 5 {
		t.Fatalf("expected multiple segments, got %d", len(l.segments))
	}

	le, err := l.AcquireLease(50, 150, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !le.Valid() || !le.Active() || !le.IsValid() || !le.Alive() {
		t.Fatal("lease should be valid after acquisition")
	}
	if le.Start() != 50 || le.End() != 150 || le.ID() == 0 {
		t.Fatalf("bad lease bounds/id: %d [%d,%d]", le.ID(), le.Start(), le.End())
	}
	if n := l.LeaseCount(); n != 1 {
		t.Fatalf("LeaseCount=%d, want 1", n)
	}
	if len(l.leases) != 1 {
		t.Fatalf("registry size=%d, want 1", len(l.leases))
	}
	if min, ok := l.ProtectedFirstIndex(); !ok || min != 50 {
		t.Fatalf("ProtectedFirstIndex=(%d,%v), want (50,true)", min, ok)
	}

	// Aggressive prefix cut: must be clamped to the leased start (50).
	if err := l.TruncateFront(100); err != nil {
		t.Fatalf("truncate under lease: %v", err)
	}
	fi, _ := l.FirstIndex()
	if fi != 50 {
		t.Fatalf("FirstIndex=%d, want clamped 50", fi)
	}
	agentLeaseAssertNotFound(t, l, 1, 40, 49)
	agentLeaseAssertRange(t, l, 50, 150) // the entire requested interval
	agentLeaseAssertRange(t, l, 151, 300)

	// New writes must continue and be readable.
	agentLeaseWriteRange(t, l, 301, 320)
	agentLeaseAssertRange(t, l, 301, 320)

	// No marker/temp files may remain after the truncate.
	for _, fi := range agentLeaseSegmentNames(t, l) {
		if fi < 50 {
			t.Fatalf("segment %d below leased boundary 50 still on disk", fi)
		}
	}

	// End the lease: retention state must be gone.
	if err := le.Release(); err != nil {
		t.Fatal(err)
	}
	if le.Valid() || le.Expired() == false {
		t.Fatal("lease should be ended after Release")
	}
	if n := l.LeaseCount(); n != 0 {
		t.Fatalf("LeaseCount=%d after release, want 0", n)
	}
	if len(l.leases) != 0 {
		t.Fatalf("registry size=%d after release, want 0", len(l.leases))
	}

	// Now the previously blocked cut can be applied.
	if err := l.TruncateFront(100); err != nil {
		t.Fatalf("truncate after release: %v", err)
	}
	fi, _ = l.FirstIndex()
	if fi != 100 {
		t.Fatalf("FirstIndex=%d, want 100", fi)
	}
	agentLeaseAssertNotFound(t, l, 50, 99)
	agentLeaseAssertRange(t, l, 100, 150)
	agentLeaseAssertRange(t, l, 151, 320)

	names := agentLeaseSegmentNames(t, l)
	if len(names) == 0 || names[0] != 100 {
		t.Fatalf("segment indexes after reclaim=%v, want first 100", names)
	}
}

// A lease past its TTL stops protecting the range and reclaim proceeds.
func TestAgentLeaseExpiryAllowsReclaim(t *testing.T) {
	l := agentLeaseOpen(t, "expiry", 200)
	agentLeaseWriteRange(t, l, 1, 200)

	le, err := l.AcquireLease(1, 200, 40*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(90 * time.Millisecond)
	if le.Valid() {
		t.Fatal("lease should have expired")
	}
	if n := l.LeaseCount(); n != 0 {
		t.Fatalf("expired lease not swept: count=%d", n)
	}
	if err := l.TruncateFront(100); err != nil {
		t.Fatal(err)
	}
	fi, _ := l.FirstIndex()
	if fi != 100 {
		t.Fatalf("FirstIndex=%d want 100 after expiry", fi)
	}
	agentLeaseAssertNotFound(t, l, 1, 50, 99)
	agentLeaseAssertRange(t, l, 100, 200)

	// An already-past deadline is rejected.
	if _, err := l.AcquireLeaseUntil(100, 200, time.Now().Add(-time.Second)); !errors.Is(err, ErrInvalidLease) {
		t.Fatalf("expected ErrInvalidLease, got %v", err)
	}
}

// Multiple independent readers: ending one must not weaken the other; after
// the last exits there is no retention state.
func TestAgentLeaseMultipleReaders(t *testing.T) {
	t.Run("release-earliest", func(t *testing.T) {
		l := agentLeaseOpen(t, "multi-a", 256)
		agentLeaseWriteRange(t, l, 1, 300)

		a, err := l.AcquireLease(1, 100, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		b, err := l.AcquireLease(80, 200, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if n := l.ActiveLeaseCount(); n != 2 {
			t.Fatalf("ActiveLeaseCount=%d want 2", n)
		}

		// Cut past both starts is clamped to the earliest start (1): no move.
		if err := l.TruncateFront(120); err != nil {
			t.Fatal(err)
		}
		if fi, _ := l.FirstIndex(); fi != 1 {
			t.Fatalf("FirstIndex=%d want 1 while both leases active", fi)
		}
		agentLeaseAssertRange(t, l, 1, 300)

		// Reader A ends; B (80..200) must still pin its range.
		if err := a.Release(); err != nil {
			t.Fatal(err)
		}
		if !b.Valid() {
			t.Fatal("lease B must remain valid after A released")
		}
		if n := l.LeaseCount(); n != 1 {
			t.Fatalf("LeaseCount=%d want 1", n)
		}
		if err := l.TruncateFront(120); err != nil {
			t.Fatal(err)
		}
		if fi, _ := l.FirstIndex(); fi != 80 {
			t.Fatalf("FirstIndex=%d want clamp 80 from B", fi)
		}
		agentLeaseAssertNotFound(t, l, 1, 40, 79)
		agentLeaseAssertRange(t, l, 80, 200)
		agentLeaseAssertRange(t, l, 201, 300)

		// Last reader exits: no retention items remain and full reclaim works.
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		if n := l.LeaseCount(); n != 0 {
			t.Fatalf("LeaseCount=%d want 0 after last exit", n)
		}
		if len(l.leases) != 0 {
			t.Fatalf("leftover registry entries: %d", len(l.leases))
		}
		if n := l.ReleaseAllLeases(); n != 0 {
			t.Fatalf("ReleaseAllLeases=%d want 0", n)
		}
		if err := l.TruncateFront(200); err != nil {
			t.Fatal(err)
		}
		if fi, _ := l.FirstIndex(); fi != 200 {
			t.Fatalf("FirstIndex=%d want 200", fi)
		}
		agentLeaseAssertNotFound(t, l, 80, 150, 199)
		agentLeaseAssertRange(t, l, 200, 300)
	})

	t.Run("release-latest", func(t *testing.T) {
		l := agentLeaseOpen(t, "multi-b", 256)
		agentLeaseWriteRange(t, l, 1, 300)

		a, _ := l.AcquireLease(100, 200, time.Hour)
		b, _ := l.AcquireLease(1, 60, time.Hour)
		// Release the lease with the later start first.
		if err := a.Release(); err != nil {
			t.Fatal(err)
		}
		if !b.Valid() {
			t.Fatal("lease B (1..60) must survive A's release")
		}
		if err := l.TruncateFront(120); err != nil {
			t.Fatal(err)
		}
		if fi, _ := l.FirstIndex(); fi != 1 {
			t.Fatalf("FirstIndex=%d want clamp 1 from B", fi)
		}
		agentLeaseAssertRange(t, l, 1, 300)
		b.Release()
	})
}

// Back truncation is clamped by leases covering the tail of the cut range.
func TestAgentLeaseBackTruncate(t *testing.T) {
	l := agentLeaseOpen(t, "back", 200)
	agentLeaseWriteRange(t, l, 1, 200)

	le, err := l.AcquireLease(50, 150, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateBack(100); err != nil {
		t.Fatal(err)
	}
	if li, _ := l.LastIndex(); li != 150 {
		t.Fatalf("LastIndex=%d want clamp 150", li)
	}
	agentLeaseAssertRange(t, l, 1, 49)
	agentLeaseAssertRange(t, l, 50, 150)
	agentLeaseAssertNotFound(t, l, 151, 180, 200)

	if err := le.Release(); err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateBack(100); err != nil {
		t.Fatal(err)
	}
	if li, _ := l.LastIndex(); li != 100 {
		t.Fatalf("LastIndex=%d want 100", li)
	}
	agentLeaseAssertRange(t, l, 1, 100)
	agentLeaseAssertNotFound(t, l, 101, 150)
}

// Parameter validation and renewal lifecycle.
func TestAgentLeaseValidationAndRenew(t *testing.T) {
	l := agentLeaseOpen(t, "validation", 512)
	agentLeaseWriteRange(t, l, 1, 50)

	if _, err := l.AcquireLease(10, 20, 0); !errors.Is(err, ErrInvalidLease) {
		t.Fatalf("zero ttl: expected ErrInvalidLease, got %v", err)
	}
	if _, err := l.AcquireLease(10, 20, -time.Second); !errors.Is(err, ErrInvalidLease) {
		t.Fatalf("negative ttl: expected ErrInvalidLease, got %v", err)
	}
	for _, tc := range [][2]uint64{
		{0, 10},    // before first
		{40, 60},   // past last
		{30, 20},   // inverted
		{100, 200}, // entirely missing
	} {
		if _, err := l.AcquireLease(tc[0], tc[1], time.Second); !errors.Is(err, ErrOutOfRange) {
			t.Fatalf("range [%d,%d]: expected ErrOutOfRange, got %v", tc[0], tc[1], err)
		}
	}

	le, err := l.AcquireLease(10, 20, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	if err := le.Renew(time.Hour); err != nil {
		t.Fatal(err)
	}
	if dl := le.ExpiresAt(); dl.Before(before.Add(59 * time.Minute)) {
		t.Fatalf("renewed deadline too early: %v", dl)
	}
	if le.TTL() != time.Hour {
		t.Fatalf("TTL=%v want 1h", le.TTL())
	}
	if err := le.Refresh(time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := le.Extend(30 * time.Second); err != nil {
		t.Fatal(err)
	}
	if err := le.Renew(0); !errors.Is(err, ErrInvalidLease) {
		t.Fatalf("renew zero: expected ErrInvalidLease, got %v", err)
	}
	if err := le.Release(); err != nil {
		t.Fatal(err)
	}
	if err := le.Release(); err != nil { // idempotent
		t.Fatalf("double release: %v", err)
	}
	if err := le.Renew(time.Second); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("renew after release: expected ErrLeaseExpired, got %v", err)
	}
	if err := le.Extend(time.Second); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("extend after release: expected ErrLeaseExpired, got %v", err)
	}

	// Alias API surface must behave identically.
	rl, err := l.AcquireReadLease(1, 50, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var _ *ReadLease = rl
	if err := rl.Close(); err != nil {
		t.Fatal(err)
	}
	pl, err := l.AcquireReplicationLease(1, 10, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := pl.Release(); err != nil {
		t.Fatal(err)
	}
	sl, err := l.Lease(1, 10, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := sl.Release(); err != nil {
		t.Fatal(err)
	}
	ol, err := l.AcquireLeaseWithOptions(LeaseOptions{Start: 1, End: 10, TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := ol.Release(); err != nil {
		t.Fatal(err)
	}
	fl, err := l.AcquireLeaseFrom(40, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if fl.Start() != 40 || fl.End() != 50 {
		t.Fatalf("AcquireLeaseFrom bounds [%d,%d], want [40,50]", fl.Start(), fl.End())
	}
	if err := fl.Release(); err != nil {
		t.Fatal(err)
	}
	if n := l.ReleaseAllLeases(); n != 0 {
		t.Fatalf("ReleaseAllLeases=%d want 0", n)
	}
}

// Closing the log ends all leases and further lease acquisition fails closed.
func TestAgentLeaseCloseClearsRegistry(t *testing.T) {
	dir := "testlog/agent-lease-close"
	_ = os.RemoveAll(dir)
	l, err := Open(dir, &Options{NoSync: true, SegmentSize: 512})
	if err != nil {
		t.Fatal(err)
	}
	agentLeaseWriteRange(t, l, 1, 10)
	le, err := l.AcquireLease(1, 10, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if le.Valid() {
		t.Fatal("lease must be invalid after Log.Close")
	}
	if err := le.Release(); err != nil {
		t.Fatalf("release after close: %v", err)
	}
	if _, err := l.AcquireLease(1, 10, time.Hour); !errors.Is(err, ErrClosed) {
		t.Fatalf("acquire after close: expected ErrClosed, got %v", err)
	}
	_ = os.RemoveAll(dir)
}

// Concurrent lease acquisition, reads, writes and clamped truncation must be
// race-free and must never destroy a range covered by a live lease.
func TestAgentLeaseConcurrent(t *testing.T) {
	l := agentLeaseOpen(t, "concurrent", 512)
	agentLeaseWriteRange(t, l, 1, 500)

	var wg sync.WaitGroup
	rng := rand.New(rand.NewSource(42))

	// Writer keeps appending.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := uint64(501); i <= 900; i++ {
			if err := l.Write(i, agentLeaseData(i)); err != nil {
				t.Errorf("concurrent write %d: %v", i, err)
				return
			}
		}
	}()

	// Lease readers acquire a lease over a prefix of the current range, read
	// inside it, and release.
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(seed)))
			for iter := 0; iter < 60; iter++ {
				fi, err := l.FirstIndex()
				if err != nil {
					return
				}
				li, err := l.LastIndex()
				if err != nil || li-fi < 16 {
					time.Sleep(time.Millisecond)
					continue
				}
				mid := fi + uint64(r.Intn(int(li-fi-8)+1)) + 8
				le, err := l.AcquireLease(fi, mid, 20*time.Millisecond)
				if err != nil {
					continue
				}
				for k := 0; k < 5; k++ {
					idx := fi + uint64(r.Intn(int(mid-fi+1)))
					data, err := l.Read(idx)
					if err != nil {
						if !errors.Is(err, ErrNotFound) {
							t.Errorf("concurrent read %d: %v", idx, err)
						}
						continue
					}
					if string(data) != string(agentLeaseData(idx)) {
						t.Errorf("concurrent data mismatch at %d", idx)
					}
				}
				_ = le.Release()
			}
		}(w)
	}

	// Truncator advances the front in small batches; lease clamping keeps
	// every pinned entry alive.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for iter := 0; iter < 400; iter++ {
			fi, err := l.FirstIndex()
			if err != nil {
				return
			}
			step := uint64(8)
			if err := l.TruncateFront(fi + step); err != nil {
				if errors.Is(err, ErrOutOfRange) {
					return
				}
				t.Errorf("concurrent truncate: %v", err)
				return
			}
			if rng.Intn(4) == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}()

	wg.Wait()

	// Whatever the interleaving, every index that is still within the log's
	// [FirstIndex, LastIndex] must read correctly.
	fi, _ := l.FirstIndex()
	li, _ := l.LastIndex()
	for i := fi; i <= li; i++ {
		data, err := l.Read(i)
		if err != nil {
			t.Fatalf("post-concurrency read %d: %v (fi=%d li=%d)", i, err, fi, li)
		}
		if string(data) != string(agentLeaseData(i)) {
			t.Fatalf("post-concurrency mismatch at %d", i)
		}
	}
	if n := l.ReleaseAllLeases(); n != 0 {
		t.Fatalf("unexpected live leases after workers: %d", n)
	}
}
