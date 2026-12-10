package wal

import (
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func openBranchLog(t *testing.T, name string) *Log {
	t.Helper()
	l, err := Open("testlog/"+name, &Options{NoSync: true, LogFormat: Binary})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func fillBranchLog(t *testing.T, l *Log, from, to uint64) {
	t.Helper()
	for i := from; i <= to; i++ {
		if err := l.Write(i, []byte(dataStr(i))); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
}

// TestBranchAppendBasic checks that token-bound appends commit on the current
// branch and that an explicitly expired token is rejected without changing
// the log.
func TestBranchAppendBasic(t *testing.T) {
	os.RemoveAll("testlog/branch-basic")
	defer os.RemoveAll("testlog/branch-basic")

	l := openBranchLog(t, "branch-basic")
	defer l.Close()

	tok, err := l.Branch()
	if err != nil {
		t.Fatal(err)
	}
	if tok.gen == 0 {
		t.Fatal("expected a non-zero branch token")
	}
	fillBranchLog(t, l, 1, 10)

	// A valid token appends normally.
	if _, err := l.Append(tok, 11, []byte(dataStr(11))); err != nil {
		t.Fatalf("append on current branch: %v", err)
	}
	if data, err := l.Read(11); err != nil || string(data) != dataStr(11) {
		t.Fatalf("entry 11 mismatch: %q %v", data, err)
	}

	// Roll back to index 5.
	if err := l.TruncateBack(5); err != nil {
		t.Fatal(err)
	}
	first, _ := l.FirstIndex()
	last, _ := l.LastIndex()
	if first != 1 || last != 5 {
		t.Fatalf("expected 1/5, got %d/%d", first, last)
	}

	// A delayed write based on the pre-rollback state must now fail. The
	// indexes it would use have been rolled back.
	if _, err := l.Append(tok, 6, []byte("stale")); !errors.Is(err, ErrBranchExpired) {
		t.Fatalf("expected ErrBranchExpired, got %v", err)
	}
	// Nothing was committed by the rejected request.
	if last, _ := l.LastIndex(); last != 5 {
		t.Fatalf("expected last index 5, got %d", last)
	}
	if _, err := l.Read(6); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for stale entry, got %v", err)
	}

	// A token from the new branch can append again at index 6.
	tok2, err := l.Branch()
	if err != nil {
		t.Fatal(err)
	}
	if tok2.gen == tok.gen {
		t.Fatal("expected a new branch generation after truncation")
	}
	if _, err := l.Append(tok2, 6, []byte(dataStr(6))); err != nil {
		t.Fatalf("append on new branch: %v", err)
	}
	if data, err := l.Read(6); err != nil || string(data) != dataStr(6) {
		t.Fatalf("entry 6 mismatch: %q %v", data, err)
	}
}

// TestBranchAppendBatch checks fencing through AppendBatch and that the batch
// is retained when rejected but cleared when committed.
func TestBranchAppendBatch(t *testing.T) {
	os.RemoveAll("testlog/branch-batch")
	defer os.RemoveAll("testlog/branch-batch")

	l := openBranchLog(t, "branch-batch")
	defer l.Close()
	fillBranchLog(t, l, 1, 4)

	tok, _ := l.Branch()
	b := new(Batch)
	b.Write(5, []byte(dataStr(5)))
	b.Write(6, []byte(dataStr(6)))
	if _, err := l.AppendBatch(tok, b); err != nil {
		t.Fatal(err)
	}
	if len(b.entries) != 0 {
		t.Fatal("committed batch should be cleared")
	}

	if err := l.TruncateBack(3); err != nil {
		t.Fatal(err)
	}
	stale := new(Batch)
	stale.Write(4, []byte("stale-4"))
	if _, err := l.AppendBatch(tok, stale); !errors.Is(err, ErrBranchExpired) {
		t.Fatalf("expected ErrBranchExpired, got %v", err)
	}
	if len(stale.entries) != 1 {
		t.Fatal("rejected batch should be left intact")
	}
	if last, _ := l.LastIndex(); last != 3 {
		t.Fatalf("expected last index 3, got %d", last)
	}
}

// TestBranchExpiredAcrossReopen ensures the generation survives a close and
// reopen, keeping old tokens fenced.
func TestBranchExpiredAcrossReopen(t *testing.T) {
	path := "testlog/branch-reopen"
	os.RemoveAll(path)
	defer os.RemoveAll(path)
	opts := &Options{NoSync: true, LogFormat: JSON}

	l, err := Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	fillBranchLog(t, l, 1, 8)
	tok, _ := l.Branch()
	if err := l.TruncateBack(4); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(tok, 5, []byte("stale")); !errors.Is(err, ErrBranchExpired) {
		t.Fatalf("expected ErrBranchExpired before reopen, got %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l, err = Open(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	first, _ := l.FirstIndex()
	last, _ := l.LastIndex()
	if first != 1 || last != 4 {
		t.Fatalf("expected 1/4 after reopen, got %d/%d", first, last)
	}
	// The pre-truncation token must remain invalid after the reopen.
	if _, err := l.Append(tok, 5, []byte("stale")); !errors.Is(err, ErrBranchExpired) {
		t.Fatalf("expected ErrBranchExpired after reopen, got %v", err)
	}
	if last, _ := l.LastIndex(); last != 4 {
		t.Fatalf("expected last index 4, got %d", last)
	}

	// A freshly issued token works and continues the log correctly.
	tok2, _ := l.Branch()
	if _, err := l.Append(tok2, 5, []byte(dataStr(5))); err != nil {
		t.Fatal(err)
	}
	if data, err := l.Read(5); err != nil || string(data) != dataStr(5) {
		t.Fatalf("entry 5 mismatch: %q %v", data, err)
	}
}

// TestBranchTruncateFrontFence checks that a front truncation also starts a
// new branch and expires in-flight requests.
func TestBranchTruncateFrontFence(t *testing.T) {
	os.RemoveAll("testlog/branch-front")
	defer os.RemoveAll("testlog/branch-front")

	l := openBranchLog(t, "branch-front")
	defer l.Close()
	fillBranchLog(t, l, 1, 10)

	tok, _ := l.Branch()
	if err := l.TruncateFront(6); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(tok, 11, []byte("stale")); !errors.Is(err, ErrBranchExpired) {
		t.Fatalf("expected ErrBranchExpired, got %v", err)
	}
	tok2, _ := l.Branch()
	if _, err := l.Append(tok2, 11, []byte(dataStr(11))); err != nil {
		t.Fatal(err)
	}
	if data, err := l.Read(11); err != nil || string(data) != dataStr(11) {
		t.Fatalf("entry 11 mismatch: %q %v", data, err)
	}
}

// TestBranchNoopTruncateKeepsToken checks that a truncation that removes
// nothing does not invalidate current tokens.
func TestBranchNoopTruncateKeepsToken(t *testing.T) {
	os.RemoveAll("testlog/branch-noop")
	defer os.RemoveAll("testlog/branch-noop")

	l := openBranchLog(t, "branch-noop")
	defer l.Close()
	fillBranchLog(t, l, 1, 5)

	tok, _ := l.Branch()
	if err := l.TruncateBack(5); err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateFront(1); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(tok, 6, []byte(dataStr(6))); err != nil {
		t.Fatalf("token should survive a no-op truncation: %v", err)
	}
}

// TestBranchConcurrentAppend verifies that concurrent appends using tokens
// serialize in index order and all commit.
func TestBranchConcurrentAppend(t *testing.T) {
	os.RemoveAll("testlog/branch-concurrent")
	defer os.RemoveAll("testlog/branch-concurrent")

	l := openBranchLog(t, "branch-concurrent")
	defer l.Close()
	tok, _ := l.Branch()

	const n = 200
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := uint64(1); i <= n; i++ {
		wg.Add(1)
		go func(i uint64) {
			defer wg.Done()
			_, err := l.Append(tok, i, []byte(dataStr(i)))
			if err != nil {
				errs <- err
				return
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	last, _ := l.LastIndex()
	if last != n {
		t.Fatalf("expected last index %d, got %d", n, last)
	}
	for i := uint64(1); i <= n; i++ {
		data, err := l.Read(i)
		if err != nil || string(data) != dataStr(i) {
			t.Fatalf("entry %d mismatch: %q %v", i, data, err)
		}
	}
}

// queueLen reports the number of append requests currently parked in the
// queue. Test-only helper.
func queueLen(l *Log) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.queue)
}

// waitUntilQueue blocks until the append queue reaches n entries or the
// deadline elapses.
func waitUntilQueue(t *testing.T, l *Log, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if queueLen(l) == n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d queued requests, have %d",
		n, queueLen(l))
}

// TestBranchStaleWaitersDrained is the core regression test: an append that
// is queued and waiting when a truncation happens must be woken and failed,
// and the waiters it leaves behind must not stop valid commits on the new
// branch.
func TestBranchStaleWaitersDrained(t *testing.T) {
	os.RemoveAll("testlog/branch-drain")
	defer os.RemoveAll("testlog/branch-drain")

	l := openBranchLog(t, "branch-drain")
	defer l.Close()
	fillBranchLog(t, l, 1, 3)
	tok, _ := l.Branch()

	// Index 5 leaves index 4 missing, so this request parks in the queue
	// waiting for the gap to be filled.
	appendErr := make(chan error, 1)
	go func() {
		_, err := l.Append(tok, 5, []byte("stale-5"))
		appendErr <- err
	}()
	waitUntilQueue(t, l, 1)

	// Roll the log back while the append is parked.
	if err := l.TruncateBack(2); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	select {
	case err := <-appendErr:
		if !errors.Is(err, ErrBranchExpired) {
			t.Fatalf("expected ErrBranchExpired for queued stale write, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued stale append was not woken")
	}
	if last, _ := l.LastIndex(); last != 2 {
		t.Fatalf("expected last index 2, got %d", last)
	}
	if queueLen(l) != 0 {
		t.Fatalf("expected empty waiter queue, got %d", queueLen(l))
	}

	// Valid writes on the new branch must still commit promptly even though a
	// stale waiter was just rejected.
	tok2, _ := l.Branch()
	done := make(chan error, 1)
	go func() {
		_, err := l.Append(tok2, 3, []byte(dataStr(3)))
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("valid append after drain failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("valid append after draining stale waiters blocked")
	}
	if data, err := l.Read(3); err != nil || string(data) != dataStr(3) {
		t.Fatalf("entry 3 mismatch: %q %v", data, err)
	}
}

// TestBranchManyWaitersDrained checks that every queued waiter is failed on
// truncation, not just the head, and new commits proceed afterwards.
func TestBranchManyWaitersDrained(t *testing.T) {
	os.RemoveAll("testlog/branch-drain-many")
	defer os.RemoveAll("testlog/branch-drain-many")

	l := openBranchLog(t, "branch-drain-many")
	defer l.Close()
	fillBranchLog(t, l, 1, 5)
	tok, _ := l.Branch()

	const waiters = 20
	// Every request skips at least one index (the log ends at 5), so all of
	// them park in the queue waiting for gaps.
	var wg sync.WaitGroup
	results := make([]error, waiters)
	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, results[i] = l.Append(tok, uint64(7+i),
				[]byte(fmt.Sprintf("w-%d", 7+i)))
		}(i)
	}
	waitUntilQueue(t, l, waiters)

	// Roll back while the requests are parked. They all belong to the old
	// branch and must be rejected, with no waiter left behind.
	if err := l.TruncateBack(2); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	wg.Wait()
	for i, err := range results {
		if !errors.Is(err, ErrBranchExpired) {
			t.Fatalf("waiter %d: expected ErrBranchExpired, got %v", i, err)
		}
	}
	if queueLen(l) != 0 {
		t.Fatalf("expected empty queue, got %d", queueLen(l))
	}
	if last, _ := l.LastIndex(); last != 2 {
		t.Fatalf("expected last index 2, got %d", last)
	}

	tok2, _ := l.Branch()
	if _, err := l.Append(tok2, 3, []byte(dataStr(3))); err != nil {
		t.Fatalf("valid append after mass drain: %v", err)
	}
}

// TestBranchGapFilledByOtherAppend verifies that a queued request waiting for
// a gap is committed once another Append fills the missing index, in any
// scheduling order.
func TestBranchGapFilledByOtherAppend(t *testing.T) {
	os.RemoveAll("testlog/branch-gap")
	defer os.RemoveAll("testlog/branch-gap")

	l := openBranchLog(t, "branch-gap")
	defer l.Close()
	fillBranchLog(t, l, 1, 3)
	tok, _ := l.Branch()

	// Index 5 parks; index 4 fills the gap and unblocks it.
	late := make(chan error, 1)
	go func() {
		_, err := l.Append(tok, 5, []byte(dataStr(5)))
		late <- err
	}()
	waitUntilQueue(t, l, 1)

	if _, err := l.Append(tok, 4, []byte(dataStr(4))); err != nil {
		t.Fatalf("gap-filling append failed: %v", err)
	}
	select {
	case err := <-late:
		if err != nil {
			t.Fatalf("parked append should commit after gap fill: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("parked append never committed after gap fill")
	}
	if last, _ := l.LastIndex(); last != 5 {
		t.Fatalf("expected last index 5, got %d", last)
	}
}

// TestBranchGapFilledByPlainWrite verifies that a plain Write (which carries
// no token) also unblocks a queued, token-bound append.
func TestBranchGapFilledByPlainWrite(t *testing.T) {
	os.RemoveAll("testlog/branch-gap-write")
	defer os.RemoveAll("testlog/branch-gap-write")

	l := openBranchLog(t, "branch-gap-write")
	defer l.Close()
	fillBranchLog(t, l, 1, 2)
	tok, _ := l.Branch()

	late := make(chan error, 1)
	go func() {
		_, err := l.Append(tok, 4, []byte(dataStr(4)))
		late <- err
	}()
	waitUntilQueue(t, l, 1)

	if err := l.Write(3, []byte(dataStr(3))); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-late:
		if err != nil {
			t.Fatalf("parked append should commit after Write: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("parked append never committed after Write")
	}
}

// TestBranchRollbackRewrite reproduces the scenario from the issue: after a
// TruncateBack rollback, delayed writes issued against the pre-rollback state
// must fail while the new branch is rewritten successfully, and the boundary
// reported before the rollback stays intact.
func TestBranchRollbackRewrite(t *testing.T) {
	os.RemoveAll("testlog/branch-rollback")
	defer os.RemoveAll("testlog/branch-rollback")

	l := openBranchLog(t, "branch-rollback")
	defer l.Close()
	fillBranchLog(t, l, 1, 10)
	oldTok, _ := l.Branch()

	// Simulate delayed requests computed from the pre-rollback state. They
	// skip the next index (11) so every one of them parks in the queue.
	stale := make(chan error, 3)
	for _, idx := range []uint64{12, 13, 14} {
		go func(idx uint64) {
			_, err := l.Append(oldTok, idx, []byte(fmt.Sprintf("stale-%d", idx)))
			stale <- err
		}(idx)
	}
	waitUntilQueue(t, l, 3)

	// Roll back to index 5.
	if err := l.TruncateBack(5); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		select {
		case err := <-stale:
			if !errors.Is(err, ErrBranchExpired) {
				t.Fatalf("stale request %d: expected ErrBranchExpired, got %v", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("stale request %d never resolved", i)
		}
	}

	// The committed boundary is exactly the rollback point; rejected writes
	// changed nothing.
	if first, _ := l.FirstIndex(); first != 1 {
		t.Fatalf("expected first index 1, got %d", first)
	}
	if last, _ := l.LastIndex(); last != 5 {
		t.Fatalf("expected last index 5, got %d", last)
	}
	for i := uint64(6); i <= 14; i++ {
		if _, err := l.Read(i); !errors.Is(err, ErrNotFound) {
			t.Fatalf("index %d: expected ErrNotFound, got %v", i, err)
		}
	}

	// The current branch accepts a fresh rewrite at index 6.
	newTok, _ := l.Branch()
	if _, err := l.Append(newTok, 6, []byte("rewritten-6")); err != nil {
		t.Fatalf("valid rewrite failed: %v", err)
	}
	data, err := l.Read(6)
	if err != nil || string(data) != "rewritten-6" {
		t.Fatalf("rewritten entry mismatch: %q %v", data, err)
	}
	if last, _ := l.LastIndex(); last != 6 {
		t.Fatalf("expected last index 6, got %d", last)
	}
}

// TestBranchCloseDrainsWaiters ensures Close wakes pending appends instead of
// leaking blocked goroutines.
func TestBranchCloseDrainsWaiters(t *testing.T) {
	os.RemoveAll("testlog/branch-close")
	defer os.RemoveAll("testlog/branch-close")

	l := openBranchLog(t, "branch-close")
	fillBranchLog(t, l, 1, 2)
	tok, _ := l.Branch()

	closed := make(chan error, 1)
	go func() {
		_, err := l.Append(tok, 99, []byte("gap"))
		closed <- err
	}()
	waitUntilQueue(t, l, 1)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closed:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("expected ErrClosed, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pending append was not woken by Close")
	}
}

// TestBranchGenerationAcrossTruncations checks that each truncation advances
// the generation and that tokens from every earlier generation stay fenced.
func TestBranchGenerationAcrossTruncations(t *testing.T) {
	os.RemoveAll("testlog/branch-generations")
	defer os.RemoveAll("testlog/branch-generations")

	l := openBranchLog(t, "branch-generations")
	defer l.Close()
	fillBranchLog(t, l, 1, 20)

	tok1, _ := l.Branch()
	if err := l.TruncateBack(15); err != nil {
		t.Fatal(err)
	}
	tok2, _ := l.Branch()
	if tok2.gen == tok1.gen {
		t.Fatal("generation should advance after truncation")
	}
	if err := l.TruncateFront(5); err != nil {
		t.Fatal(err)
	}
	tok3, _ := l.Branch()
	if tok3.gen <= tok2.gen {
		t.Fatalf("generation should advance again: %d -> %d", tok2.gen, tok3.gen)
	}
	if _, err := l.Append(tok1, 16, nil); !errors.Is(err, ErrBranchExpired) {
		t.Fatalf("tok1: expected ErrBranchExpired, got %v", err)
	}
	if _, err := l.Append(tok2, 16, nil); !errors.Is(err, ErrBranchExpired) {
		t.Fatalf("tok2: expected ErrBranchExpired, got %v", err)
	}
	if _, err := l.Append(tok3, 16, []byte(dataStr(16))); err != nil {
		t.Fatalf("current token should append: %v", err)
	}
}

// TestBranchCorruptMeta ensures an unreadable generation file is surfaced as
// corruption instead of silently disabling fencing after a reopen.
func TestBranchCorruptMeta(t *testing.T) {
	path := "testlog/branch-meta-corrupt"
	os.RemoveAll(path)
	defer os.RemoveAll(path)

	l, err := Open(path, &Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	fillBranchLog(t, l, 1, 4)
	if err := l.TruncateBack(2); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ioutil.WriteFile(filepath.Join(path, metaName),
		[]byte("not-a-number"), 0640); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, &Options{NoSync: true}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("expected ErrCorrupt, got %v", err)
	}
}

// TestBranchZeroTokenRejected checks that an uninitialized token can never be
// confused with the first real branch (generation one).
func TestBranchZeroTokenRejected(t *testing.T) {
	os.RemoveAll("testlog/branch-zero")
	defer os.RemoveAll("testlog/branch-zero")

	l := openBranchLog(t, "branch-zero")
	defer l.Close()
	if _, err := l.Append(Branch{}, 1, []byte(dataStr(1))); !errors.Is(err, ErrBranchExpired) {
		t.Fatalf("expected ErrBranchExpired for zero token, got %v", err)
	}
	if last, _ := l.LastIndex(); last != 0 {
		t.Fatalf("zero token must not write, last=%d", last)
	}
}
