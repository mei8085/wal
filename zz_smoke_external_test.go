package wal_test

import (
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/tidwall/wal"
)

func TestZZSmokeExternalLeaseNarrative(t *testing.T) {
	dir := "testlog/zz-smoke-external"
	_ = os.RemoveAll(dir)
	defer os.RemoveAll(dir)

	l, err := wal.Open(dir, &wal.Options{NoSync: true, SegmentSize: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	mk := func(i uint64) []byte { return []byte(fmt.Sprintf("smoke-%04d", i)) }
	for i := uint64(1); i <= 300; i++ {
		if err := l.Write(i, mk(i)); err != nil {
			t.Fatal(err)
		}
	}

	// Replica starts streaming the whole backlog and takes a bounded lease.
	lease, err := l.AcquireLease(1, 300, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !lease.Valid() {
		t.Fatal("lease not valid")
	}

	// Writer-side compaction tries to cut the front to 150; the lease pins 1..300.
	if err := l.TruncateFront(150); err != nil {
		t.Fatalf("truncate under lease: %v", err)
	}
	fi, _ := l.FirstIndex()
	if fi != 1 {
		t.Fatalf("FirstIndex=%d want 1 (lease clamped)", fi)
	}
	for i := uint64(1); i <= 300; i++ {
		b, err := l.Read(i)
		if err != nil || string(b) != string(mk(i)) {
			t.Fatalf("leased range lost at %d: %v %q", i, err, b)
		}
	}
	// New writes keep flowing.
	if err := l.Write(301, mk(301)); err != nil {
		t.Fatal(err)
	}
	if b, err := l.Read(301); err != nil || string(b) != string(mk(301)) {
		t.Fatalf("new write unreadable: %v", err)
	}

	// A second independent reader.
	lease2, err := l.AcquireReadLease(200, 301, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if n := l.LeaseCount(); n != 2 {
		t.Fatalf("LeaseCount=%d want 2", n)
	}
	// First reader finishes; second (short) lease still covers its range.
	if err := lease.Release(); err != nil {
		t.Fatal(err)
	}
	if !lease2.Valid() {
		t.Fatal("second lease should still be valid")
	}
	if err := l.TruncateFront(250); err != nil {
		t.Fatal(err)
	}
	if fi, _ := l.FirstIndex(); fi != 200 {
		t.Fatalf("FirstIndex=%d want clamp 200 from lease2", fi)
	}
	if _, err := l.Read(100); !errors.Is(err, wal.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for 100, got %v", err)
	}
	for i := uint64(200); i <= 301; i++ {
		if _, err := l.Read(i); err != nil {
			t.Fatalf("lease2 range read %d: %v", i, err)
		}
	}

	// Wait for the short lease to expire; then full reclaim is allowed.
	time.Sleep(350 * time.Millisecond)
	if lease2.Valid() {
		t.Fatal("lease2 should have expired")
	}
	if n := l.LeaseCount(); n != 0 {
		t.Fatalf("LeaseCount=%d want 0 after expiry sweep", n)
	}
	if err := l.TruncateFront(301); err != nil {
		t.Fatal(err)
	}
	if fi, _ := l.FirstIndex(); fi != 301 {
		t.Fatalf("FirstIndex=%d want 301", fi)
	}
	if _, err := l.Read(250); !errors.Is(err, wal.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after reclaim, got %v", err)
	}
	if b, err := l.Read(301); err != nil || string(b) != string(mk(301)) {
		t.Fatalf("last entry missing: %v %q", err, b)
	}
}
