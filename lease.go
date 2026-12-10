package wal

import (
	"errors"
	"time"
)

// Lease errors.
var (
	// ErrLeaseExpired is returned when a lease operation (such as Renew) is
	// attempted on a lease that has already been released or reached its
	// deadline.
	ErrLeaseExpired = errors.New("lease expired")

	// ErrInvalidLease is returned when a lease is requested with invalid
	// parameters, such as a non-positive TTL or an empty range.
	ErrInvalidLease = errors.New("invalid lease")
)

// Lease is a time-limited replication read lease.
//
// A lease pins the inclusive index range [Start, End] for the duration of its
// TTL. While the lease is still valid, the log's prefix and suffix truncation
// operations are clamped so that every entry in the leased range remains
// available to the replication reader. Normal writes and segment rolling are
// unaffected and new entries may continue to be appended.
//
// A lease ends when Release (or Close) is called or when its deadline passes.
// Leases are independent: releasing one lease never affects another lease that
// is still within its validity period. Once the last lease for a range is gone
// the covered segments are eligible for reclamation again and no retention
// state is left behind.
//
// A Lease is safe for concurrent use.
type Lease struct {
	log       *Log
	id        uint64
	start     uint64
	end       uint64
	ttl       time.Duration
	issuedAt  time.Time
	expiresAt time.Time
	released  bool
}

// LeaseOptions describes a lease request. It is accepted by
// Log.AcquireLeaseWithOptions for callers that prefer a single options value.
type LeaseOptions struct {
	// Start is the first index covered by the lease (inclusive).
	Start uint64
	// End is the last index covered by the lease (inclusive).
	End uint64
	// TTL is the time-to-live. Must be greater than zero.
	TTL time.Duration
}

// ReadLease is an alias of Lease. The two names are interchangeable and refer
// to the same type and methods.
type ReadLease = Lease

// AcquireLease acquires a time-limited replication read lease that retains the
// inclusive index range [start, end].
//
// The range must exist in the log at the time of the call
// (FirstIndex <= start <= end <= LastIndex) and ttl must be positive. The
// returned lease remains valid until Release is called or ttl elapses. While
// valid, TruncateFront and TruncateBack cannot remove entries inside the
// leased range; the truncation boundary is clamped to the lease's range.
//
// Multiple leases may be held concurrently and each is tracked independently.
func (l *Log) AcquireLease(start, end uint64, ttl time.Duration) (*Lease, error) {
	return l.acquireLease(start, end, ttl, time.Now())
}

// AcquireReadLease is an alias of AcquireLease that returns a *ReadLease,
// which is the same type as *Lease.
func (l *Log) AcquireReadLease(start, end uint64, ttl time.Duration) (*ReadLease, error) {
	return l.AcquireLease(start, end, ttl)
}

// AcquireReplicationLease is an alias of AcquireLease with a name that mirrors
// the replication use case.
func (l *Log) AcquireReplicationLease(start, end uint64, ttl time.Duration) (*Lease, error) {
	return l.AcquireLease(start, end, ttl)
}

// AcquireReplicationReadLease is an alias of AcquireLease.
func (l *Log) AcquireReplicationReadLease(start, end uint64, ttl time.Duration) (*Lease, error) {
	return l.AcquireLease(start, end, ttl)
}

// Lease is a concise alias of AcquireLease.
func (l *Log) Lease(start, end uint64, ttl time.Duration) (*Lease, error) {
	return l.AcquireLease(start, end, ttl)
}

// NewLease is an alias of AcquireLease using a constructor-style name.
func (l *Log) NewLease(start, end uint64, ttl time.Duration) (*Lease, error) {
	return l.AcquireLease(start, end, ttl)
}

// CreateLease is an alias of AcquireLease.
func (l *Log) CreateLease(start, end uint64, ttl time.Duration) (*Lease, error) {
	return l.AcquireLease(start, end, ttl)
}

// PinRange acquires a lease for [start, end] and returns its identifier. The
// lease is released later with Unpin (or by releasing the returned lease
// handle). This supports callers that track leases by numeric ID.
func (l *Log) PinRange(start, end uint64, ttl time.Duration) (uint64, error) {
	le, err := l.AcquireLease(start, end, ttl)
	if err != nil {
		return 0, err
	}
	return le.ID(), nil
}

// Unpin releases the lease with the given ID. It is a no-op when no active
// lease exists for the ID.
func (l *Log) Unpin(id uint64) error {
	return l.ReleaseLease(id)
}

// AcquireLeaseWithOptions acquires a lease using the provided options.
func (l *Log) AcquireLeaseWithOptions(opts LeaseOptions) (*Lease, error) {
	return l.AcquireLease(opts.Start, opts.End, opts.TTL)
}

// AcquireLeaseUntil acquires a lease that remains valid until the absolute
// deadline. A deadline in the past results in ErrInvalidLease.
func (l *Log) AcquireLeaseUntil(start, end uint64, deadline time.Time) (*Lease, error) {
	ttl := time.Until(deadline)
	if ttl <= 0 {
		return nil, ErrInvalidLease
	}
	return l.AcquireLease(start, end, ttl)
}

// AcquireLeaseFrom acquires a lease covering [from, current LastIndex]. The
// upper bound is the last index at acquisition time; entries appended later
// are not part of the requested range.
func (l *Log) AcquireLeaseFrom(from uint64, ttl time.Duration) (*Lease, error) {
	last, err := l.LastIndex()
	if err != nil {
		return nil, err
	}
	return l.AcquireLease(from, last, ttl)
}

func (l *Log) acquireLease(start, end uint64, ttl time.Duration,
	now time.Time,
) (*Lease, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.corrupt {
		return nil, ErrCorrupt
	} else if l.closed {
		return nil, ErrClosed
	}
	if ttl <= 0 {
		return nil, ErrInvalidLease
	}
	if start > end || start < l.firstIndex || end > l.lastIndex {
		return nil, ErrOutOfRange
	}
	l.sweepLeasesLocked(now)
	l.nextLeaseID++
	le := &Lease{
		log:       l,
		id:        l.nextLeaseID,
		start:     start,
		end:       end,
		ttl:       ttl,
		issuedAt:  now,
		expiresAt: now.Add(ttl),
	}
	if l.leases == nil {
		l.leases = make(map[uint64]*Lease)
	}
	l.leases[le.id] = le
	return le, nil
}

// sweepLeasesLocked removes leases that have been released or whose deadline
// has passed. Caller must hold l.mu.
func (l *Log) sweepLeasesLocked(now time.Time) {
	if len(l.leases) == 0 {
		return
	}
	for id, le := range l.leases {
		if le.released || !now.Before(le.expiresAt) {
			delete(l.leases, id)
		}
	}
}

// leaseFrontCut clamps a requested TruncateFront boundary so that no active
// lease loses any entry in its range. The returned index is the effective
// new first index and is never greater than the requested index. Caller must
// hold l.mu.
func (l *Log) leaseFrontCut(requested uint64) uint64 {
	l.sweepLeasesLocked(time.Now())
	cut := requested
	for _, le := range l.leases {
		if le.start < cut {
			cut = le.start
		}
	}
	return cut
}

// leaseBackCut clamps a requested TruncateBack boundary so that no active
// lease loses any entry in its range. The returned index is the effective new
// last index and is never less than the requested index. Caller must hold
// l.mu.
func (l *Log) leaseBackCut(requested uint64) uint64 {
	l.sweepLeasesLocked(time.Now())
	cut := requested
	for _, le := range l.leases {
		if le.end > cut {
			cut = le.end
		}
	}
	return cut
}

// LeaseCount returns the number of currently active leases. Expired leases
// are swept as a side effect.
func (l *Log) LeaseCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sweepLeasesLocked(time.Now())
	return len(l.leases)
}

// ActiveLeaseCount is an alias of LeaseCount.
func (l *Log) ActiveLeaseCount() int {
	return l.LeaseCount()
}

// ProtectedFirstIndex returns the smallest start index pinned by any active
// lease. The boolean is false when no lease is currently active.
func (l *Log) ProtectedFirstIndex() (uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sweepLeasesLocked(time.Now())
	var min uint64
	found := false
	for _, le := range l.leases {
		if !found || le.start < min {
			min = le.start
			found = true
		}
	}
	return min, found
}

// ReleaseLease releases the lease with the given ID. It is a no-op when no
// such active lease exists.
func (l *Log) ReleaseLease(id uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if le, ok := l.leases[id]; ok {
		delete(l.leases, id)
		le.released = true
	}
	return nil
}

// ReleaseAllLeases ends every active lease and removes all retention state.
// It returns the number of leases that were active.
func (l *Log) ReleaseAllLeases() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(l.leases)
	for _, le := range l.leases {
		le.released = true
	}
	l.leases = nil
	return n
}

// ID returns the lease's unique identifier within its Log.
func (le *Lease) ID() uint64 {
	return le.id
}

// Start returns the first index covered by the lease (inclusive).
func (le *Lease) Start() uint64 {
	return le.start
}

// End returns the last index covered by the lease (inclusive).
func (le *Lease) End() uint64 {
	return le.end
}

// TTL returns the duration originally granted to the lease.
func (le *Lease) TTL() time.Duration {
	le.log.mu.RLock()
	defer le.log.mu.RUnlock()
	return le.ttl
}

// IssuedAt returns the time at which the lease was acquired.
func (le *Lease) IssuedAt() time.Time {
	return le.issuedAt
}

// ExpiresAt returns the lease's current deadline. Renew or Extend may move it.
func (le *Lease) ExpiresAt() time.Time {
	le.log.mu.RLock()
	defer le.log.mu.RUnlock()
	return le.expiresAt
}

// Deadline is an alias of ExpiresAt.
func (le *Lease) Deadline() time.Time {
	return le.ExpiresAt()
}

// Range returns the inclusive [start, end] index interval covered by the lease.
func (le *Lease) Range() (uint64, uint64) {
	return le.start, le.end
}

// Valid reports whether the lease is still active: it has not been released
// and its deadline has not passed.
func (le *Lease) Valid() bool {
	l := le.log
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sweepLeasesLocked(time.Now())
	_, ok := l.leases[le.id]
	return ok
}

// Active is an alias of Valid.
func (le *Lease) Active() bool {
	return le.Valid()
}

// IsValid is an alias of Valid.
func (le *Lease) IsValid() bool {
	return le.Valid()
}

// Alive is an alias of Valid.
func (le *Lease) Alive() bool {
	return le.Valid()
}

// Expired reports whether the lease has ended (released or past deadline).
func (le *Lease) Expired() bool {
	return !le.Valid()
}

// Release ends the lease early and removes its retention entry from the log.
// It is idempotent: releasing an already released or expired lease returns nil.
// After Release the covered range is eligible for truncation again, subject
// to any other leases that still cover it.
func (le *Lease) Release() error {
	l := le.log
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.leases != nil {
		delete(l.leases, le.id)
	}
	le.released = true
	return nil
}

// Close is an alias of Release. It allows leases to be used with defer in the
// same style as Log.Close.
func (le *Lease) Close() error {
	return le.Release()
}

// Stop is an alias of Release.
func (le *Lease) Stop() error {
	return le.Release()
}

// Renew extends the lease deadline to now+ttl. It returns ErrLeaseExpired if
// the lease has already been released or expired.
func (le *Lease) Renew(ttl time.Duration) error {
	if ttl <= 0 {
		return ErrInvalidLease
	}
	l := le.log
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sweepLeasesLocked(time.Now())
	if _, ok := l.leases[le.id]; !ok {
		return ErrLeaseExpired
	}
	now := time.Now()
	le.ttl = ttl
	le.expiresAt = now.Add(ttl)
	return nil
}

// Refresh is an alias of Renew.
func (le *Lease) Refresh(ttl time.Duration) error {
	return le.Renew(ttl)
}

// Extend prolongs the current deadline by d. If the deadline has already
// passed the lease is considered ended and ErrLeaseExpired is returned.
func (le *Lease) Extend(d time.Duration) error {
	if d <= 0 {
		return ErrInvalidLease
	}
	l := le.log
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sweepLeasesLocked(time.Now())
	if _, ok := l.leases[le.id]; !ok {
		return ErrLeaseExpired
	}
	now := time.Now()
	if le.expiresAt.Before(now) {
		return ErrLeaseExpired
	}
	le.expiresAt = le.expiresAt.Add(d)
	return nil
}
