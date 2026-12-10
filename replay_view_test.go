package wal

import (
	"io"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// readAllView drains a replay view and returns the number of records and the
// position of every record that was read.
func readAllView(t *testing.T, r *Reader) (int, []*ChunkPosition) {
	t.Helper()
	count := 0
	var positions []*ChunkPosition
	for {
		data, pos, err := r.Next()
		if err == io.EOF {
			break
		}
		assert.Nil(t, err)
		assert.NotNil(t, data)
		assert.NotNil(t, pos)
		positions = append(positions, pos)
		count++
	}
	return count, positions
}

// A view created at time T must only expose records that were fully present at
// T. Records appended later, and rotations that happen afterwards, must never
// leak into the view, no matter when iteration actually starts.
func TestWAL_ReplayView_PointInTimeConsistency(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-replay-view-consistency")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		// small segment so that appends force several rotations.
		SegmentSize: 256 * KB,
	}
	w, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(w)

	val := strings.Repeat("v", 1024)

	// write an initial batch and remember their positions.
	const initial = 200
	initialPositions := make([]*ChunkPosition, 0, initial)
	for i := 0; i < initial; i++ {
		pos, err := w.Write([]byte(val))
		assert.Nil(t, err)
		initialPositions = append(initialPositions, pos)
	}

	// create the replay view now.
	view, err := w.NewReplayView()
	assert.Nil(t, err)

	// keep appending + rotating *after* the view was created, including enough
	// data to span multiple new segment files.
	const later = 1000
	for i := 0; i < later; i++ {
		_, err := w.Write([]byte(val))
		assert.Nil(t, err)
	}
	// force an explicit rotation too.
	assert.Nil(t, w.OpenNewActiveSegment())
	for i := 0; i < later; i++ {
		_, err := w.Write([]byte(val))
		assert.Nil(t, err)
	}

	// Deliberately iterate only now, long after creation, to prove the result
	// does not depend on when reading starts.
	count, viewPositions := readAllView(t, view)
	assert.Equal(t, initial, count)

	// the view's positions must match the positions handed out at write time.
	assert.Equal(t, len(initialPositions), len(viewPositions))
	for i := range initialPositions {
		assert.Equal(t, initialPositions[i].SegmentId, viewPositions[i].SegmentId)
		assert.Equal(t, initialPositions[i].BlockNumber, viewPositions[i].BlockNumber)
		assert.Equal(t, initialPositions[i].ChunkOffset, viewPositions[i].ChunkOffset)
	}

	// every record must still be addressable through the WAL by its position.
	for _, pos := range viewPositions {
		data, err := w.Read(pos)
		assert.Nil(t, err)
		assert.Equal(t, val, string(data))
	}

	assert.Nil(t, view.Close())
}

// A second view created after more writes must reflect the new state while the
// first view remains pinned to its own snapshot: views are independent.
func TestWAL_ReplayView_IndependentSnapshots(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-replay-view-independent")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    128 * KB,
	}
	w, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(w)

	val := []byte("record")

	const first = 50
	for i := 0; i < first; i++ {
		_, err := w.Write(val)
		assert.Nil(t, err)
	}
	view1, err := w.NewReplayView()
	assert.Nil(t, err)

	const second = 300 // enough to rotate segments
	for i := 0; i < second; i++ {
		_, err := w.Write(val)
		assert.Nil(t, err)
	}
	view2, err := w.NewReplayView()
	assert.Nil(t, err)

	c1, _ := readAllView(t, view1)
	c2, _ := readAllView(t, view2)
	assert.Equal(t, first, c1)
	assert.Equal(t, first+second, c2)

	assert.Nil(t, view1.Close())
	assert.Nil(t, view2.Close())
}

// Closing a view must release every segment descriptor it holds, and reading
// afterwards must fail with ErrClosed. Closing twice must be safe.
func TestWAL_ReplayView_CloseReleasesResources(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-replay-view-close")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    64 * KB,
	}
	w, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(w)

	// write enough to create several segment files.
	for i := 0; i < 500; i++ {
		_, err := w.Write([]byte(strings.Repeat("x", 1024)))
		assert.Nil(t, err)
	}

	view, err := w.NewReplayView()
	assert.Nil(t, err)
	assert.NotEmpty(t, view.ownedSegments)
	ownedSegments := view.ownedSegments

	// none of the private descriptors may be the same object as the WAL's.
	for _, seg := range ownedSegments {
		assert.NotSame(t, w.activeSegment, seg)
		assert.False(t, seg.closed)
	}

	assert.Nil(t, view.Close())

	// every owned segment must now be closed, releasing its descriptor.
	for _, seg := range ownedSegments {
		assert.True(t, seg.closed)
	}

	// reading after close returns ErrClosed.
	_, _, err = view.Next()
	assert.ErrorIs(t, err, ErrClosed)

	// double close is a no-op and must not panic/error.
	assert.Nil(t, view.Close())
}

// The view survives the WAL being closed: it owns its own descriptors, so the
// snapshot remains fully readable until the view itself is closed.
func TestWAL_ReplayView_OutlivesWALClose(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-replay-view-outlive")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    128 * KB,
	}
	w, err := Open(opts)
	assert.Nil(t, err)

	const n = 300
	for i := 0; i < n; i++ {
		_, err := w.Write([]byte(strings.Repeat("y", 512)))
		assert.Nil(t, err)
	}

	view, err := w.NewReplayView()
	assert.Nil(t, err)

	// close the WAL (but keep the files on disk).
	assert.Nil(t, w.Close())

	// the view must still iterate the full snapshot using its own fds.
	count, _ := readAllView(t, view)
	assert.Equal(t, n, count)

	assert.Nil(t, view.Close())
	assert.Nil(t, os.RemoveAll(dir))
}

// Concurrent appenders/rotators must not perturb a replay view, and many views
// must coexist without interfering with each other or with writes.
func TestWAL_ReplayView_Concurrent(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-replay-view-concurrent")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    128 * KB,
	}
	w, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(w)

	const base = 400
	for i := 0; i < base; i++ {
		_, err := w.Write([]byte(strings.Repeat("c", 256)))
		assert.Nil(t, err)
	}

	var wg sync.WaitGroup

	// several views taken at the same instant, each must see exactly `base`.
	const viewCount = 5
	views := make([]*Reader, viewCount)
	for i := 0; i < viewCount; i++ {
		v, err := w.NewReplayView()
		assert.Nil(t, err)
		views[i] = v
	}

	// background writer keeps appending and occasionally rotating.
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = w.Write([]byte(strings.Repeat("c", 256)))
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = w.OpenNewActiveSegment()
			}
		}
	}()

	// every frozen view must report exactly the snapshot size despite the churn.
	for _, v := range views {
		count, _ := readAllView(t, v)
		assert.Equal(t, base, count)
	}

	close(stop)
	wg.Wait()

	for _, v := range views {
		assert.Nil(t, v.Close())
	}
}

// A view over an empty WAL must iterate zero records, and later appends must
// not retroactively appear in it.
func TestWAL_ReplayView_Empty(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-replay-view-empty")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    128 * KB,
	}
	w, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(w)

	view, err := w.NewReplayView()
	assert.Nil(t, err)

	// empty snapshot: the first Next returns EOF.
	_, _, err = view.Next()
	assert.Equal(t, io.EOF, err)

	// writes after the empty view was created still must not show up.
	for i := 0; i < 100; i++ {
		_, err := w.Write([]byte("late"))
		assert.Nil(t, err)
	}
	count, _ := readAllView(t, view)
	assert.Equal(t, 0, count)
	assert.Nil(t, view.Close())
}

// The record *content* returned by a frozen view must be byte-for-byte the data
// that existed at creation time, including values spanning multiple blocks.
func TestWAL_ReplayView_ContentAndPositions(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-replay-view-content")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    128 * KB,
	}
	w, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(w)

	// mix small records and ones spanning multiple 32KB blocks.
	values := [][]byte{
		[]byte("small-0"),
		[]byte(strings.Repeat("a", blockSize+123)),
		[]byte(strings.Repeat("b", blockSize*3+7)),
		[]byte("small-1"),
	}
	positions := make([]*ChunkPosition, len(values))
	for i, v := range values {
		pos, err := w.Write(v)
		assert.Nil(t, err)
		positions[i] = pos
	}

	view, err := w.NewReplayView()
	assert.Nil(t, err)

	// overwrite-style churn afterwards must not change view content.
	for i := 0; i < 500; i++ {
		_, err := w.Write([]byte(strings.Repeat("z", 4096)))
		assert.Nil(t, err)
	}

	gotPositions := make([]*ChunkPosition, 0, len(values))
	idx := 0
	for {
		data, pos, err := view.Next()
		if err == io.EOF {
			break
		}
		assert.Nil(t, err)
		assert.Equal(t, values[idx], data)
		gotPositions = append(gotPositions, pos)
		idx++
	}
	assert.Equal(t, len(values), idx)

	for i := range positions {
		assert.Equal(t, positions[i].SegmentId, gotPositions[i].SegmentId)
		assert.Equal(t, positions[i].BlockNumber, gotPositions[i].BlockNumber)
		assert.Equal(t, positions[i].ChunkOffset, gotPositions[i].ChunkOffset)
	}
	assert.Nil(t, view.Close())
}

// A regular (non-view) reader's Close is a no-op and the WAL keeps working.
func TestWAL_RegularReader_CloseIsNoOp(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-regular-reader-close")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    128 * KB,
	}
	w, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(w)

	for i := 0; i < 100; i++ {
		_, err := w.Write([]byte("hello"))
		assert.Nil(t, err)
	}

	r := w.NewReader()
	assert.Nil(t, r.Close())
	// WAL files are untouched: a fresh reader still sees all data.
	count, _ := readAllView(t, w.NewReader())
	assert.Equal(t, 100, count)
}
