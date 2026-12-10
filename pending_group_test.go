package wal

import (
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// newGroupTestWAL opens a WAL in a temporary directory and returns it together
// with its options so tests can reopen it.
func newGroupTestWAL(t *testing.T, name string, segmentSize int64) (*WAL, Options) {
	t.Helper()
	dir, err := os.MkdirTemp("", name)
	assert.Nil(t, err)
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    segmentSize,
	}
	w, err := Open(opts)
	assert.Nil(t, err)
	return w, opts
}

// groupPositionsMatch asserts that positions follow input order by reading each
// record back through the WAL.
func assertPositionsReadBack(t *testing.T, w *WAL, positions []*ChunkPosition, want [][]byte) {
	t.Helper()
	assert.Equal(t, len(want), len(positions))
	for i, pos := range positions {
		assert.NotNil(t, pos)
		got, err := w.Read(pos)
		assert.Nil(t, err)
		assert.Equal(t, string(want[i]), string(got))
	}
}

// Rolling back one group must not delete or commit the records buffered by a
// different, still-open group. The surviving group's commit must produce one
// persistent position per input record, in input order.
func TestPendingWritesGroup_IndependentRollback(t *testing.T) {
	w, opts := newGroupTestWAL(t, "wal-group-independent-rollback", 2*MB)
	defer destroyWAL(w)

	g1 := w.NewPendingWritesGroup()
	g2 := w.NewPendingWritesGroup()

	vals1 := make([][]byte, 200)
	vals2 := make([][]byte, 300)
	for i := range vals1 {
		vals1[i] = []byte(fmt.Sprintf("group1-%04d-%s", i, strings.Repeat("a", 600)))
		g1.PendingWrites(vals1[i])
	}
	for i := range vals2 {
		vals2[i] = []byte(fmt.Sprintf("group2-%04d-%s", i, strings.Repeat("b", 600)))
		g2.PendingWrites(vals2[i])
	}

	// discard group1; group2 must be completely unaffected.
	g1.ClearPendingWrites()
	assert.True(t, g1.Finished())
	assert.Equal(t, 0, g1.Len())
	assert.Equal(t, int64(0), g1.PendingSize())

	// nothing from group1 was committed.
	assert.True(t, w.IsEmpty())

	positions, err := g2.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, len(vals2), len(positions))
	assertPositionsReadBack(t, w, positions, vals2)

	// only group2's records exist in the WAL.
	count := 0
	reader := w.NewReader()
	for {
		data, _, err := reader.Next()
		if err == io.EOF {
			break
		}
		assert.Nil(t, err)
		assert.Equal(t, string(vals2[count]), string(data))
		count++
	}
	assert.Equal(t, len(vals2), count)

	// rollback after commit of the other group is inert on g2 (already finished).
	g2.Rollback()
	assert.True(t, g2.Finished())
	assert.Equal(t, len(vals2), countForReader(t, w))

	_ = opts
}

func countForReader(t *testing.T, w *WAL) int {
	t.Helper()
	count := 0
	reader := w.NewReader()
	for {
		_, _, err := reader.Next()
		if err == io.EOF {
			break
		}
		assert.Nil(t, err)
		count++
	}
	return count
}

// Committing one group must not include (or lose) the buffered records of
// another group, and each committed group reports its own positions in order.
func TestPendingWritesGroup_IndependentCommit(t *testing.T) {
	w, _ := newGroupTestWAL(t, "wal-group-independent-commit", 8*MB)
	defer destroyWAL(w)

	g1 := w.NewPendingWritesGroup()
	g2 := w.NewPendingWritesGroup()

	vals1 := [][]byte{[]byte("g1-0"), []byte("g1-1"), []byte("g1-2")}
	vals2 := [][]byte{[]byte("g2-0"), []byte("g2-1")}
	for _, v := range vals1 {
		g1.PendingWrites(v)
	}
	for _, v := range vals2 {
		g2.PendingWrites(v)
	}

	pos1, err := g1.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, len(vals1), len(pos1))
	assertPositionsReadBack(t, w, pos1, vals1)

	// committing g1 must not have written g2's records.
	assert.Equal(t, len(vals1), countForReader(t, w))

	pos2, err := g2.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, len(vals2), len(pos2))
	assertPositionsReadBack(t, w, pos2, vals2)

	// total on-disk records are exactly both groups' records.
	assert.Equal(t, len(vals1)+len(vals2), countForReader(t, w))

	// g2's positions must come after g1's, and its records are distinct.
	for i, p := range pos2 {
		data, err := w.Read(p)
		assert.Nil(t, err)
		assert.Equal(t, string(vals2[i]), string(data))
	}
}

// Repeated operations on a finished group must not append new persistent
// records, regardless of which operation "finished" it.
func TestPendingWritesGroup_FinishedGroupIdempotent(t *testing.T) {
	w, _ := newGroupTestWAL(t, "wal-group-finished-idempotent", 8*MB)
	defer destroyWAL(w)

	// commit path: commit twice.
	g := w.NewPendingWritesGroup()
	for i := 0; i < 5; i++ {
		g.PendingWrites([]byte(fmt.Sprintf("commit-%d", i)))
	}
	pos, err := g.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, 5, len(pos))
	assert.Equal(t, 5, countForReader(t, w))

	pos2, err := g.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, 0, len(pos2))
	assert.Equal(t, 5, countForReader(t, w))

	// writing into a finished group is ignored.
	g.PendingWrites([]byte("late-write"))
	assert.Equal(t, 0, g.Len())
	pos3, err := g.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, 0, len(pos3))
	assert.Equal(t, 5, countForReader(t, w))

	// rollback path: discard twice, then try to commit.
	g2 := w.NewPendingWritesGroup()
	g2.PendingWrites([]byte("discarded"))
	g2.Rollback()
	assert.Equal(t, 5, countForReader(t, w))
	g2.Rollback()
	pos4, err := g2.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, 0, len(pos4))
	assert.Equal(t, 5, countForReader(t, w))
}

// Records that span multiple blocks must replay in the same order they were
// appended to the group, both during the same run and after reopening the WAL.
func TestPendingWritesGroup_CrossBlockReplayOrder(t *testing.T) {
	w, opts := newGroupTestWAL(t, "wal-group-cross-block", 4*MB)

	// mixed sizes, some of them much larger than a block (32KB).
	sizes := []int{
		100,
		blockSize + 10,
		2*blockSize + 123,
		5,
		blockSize*3 + 7,
		1024,
	}
	vals := make([][]byte, len(sizes))
	for i, s := range sizes {
		// content encodes its index so order is checkable.
		vals[i] = []byte(fmt.Sprintf("[%d]%s", i, strings.Repeat(string(rune('a'+i)), s)))
	}

	g := w.NewPendingWritesGroup()
	for _, v := range vals {
		g.PendingWrites(v)
	}
	positions, err := g.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, len(vals), len(positions))
	assertPositionsReadBack(t, w, positions, vals)

	// iterate the live WAL.
	var live [][]byte
	reader := w.NewReader()
	for {
		data, _, err := reader.Next()
		if err == io.EOF {
			break
		}
		assert.Nil(t, err)
		live = append(live, data)
	}
	assert.Equal(t, len(vals), len(live))
	for i := range vals {
		assert.Equal(t, string(vals[i]), string(live[i]))
	}

	assert.Nil(t, w.Close())

	// reopen: replay must yield the same records, in the same order.
	w2, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(w2)

	var replay [][]byte
	reader = w2.NewReader()
	for {
		data, _, err := reader.Next()
		if err == io.EOF {
			break
		}
		assert.Nil(t, err)
		replay = append(replay, data)
	}
	assert.Equal(t, len(vals), len(replay))
	for i := range vals {
		assert.Equal(t, string(vals[i]), string(replay[i]))
	}

	// the positions from the original group remain addressable after reopen.
	for i, pos := range positions {
		got, err := w2.Read(pos)
		assert.Nil(t, err)
		assert.Equal(t, string(vals[i]), string(got))
	}
}

// A large group that forces a segment rotation must still return positions in
// input order for every record.
func TestPendingWritesGroup_RotationKeepsOrder(t *testing.T) {
	w, _ := newGroupTestWAL(t, "wal-group-rotation-order", 128*KB)
	defer destroyWAL(w)

	// Fill part of the active segment so that committing the group forces a
	// rotation, while the group itself stays below the segment size limit
	// (a single group that exceeds one segment is rejected with
	// ErrPendingSizeTooLarge).
	const existing = 60
	for i := 0; i < existing; i++ {
		_, err := w.Write([]byte(strings.Repeat("e", 1024)))
		assert.Nil(t, err)
	}

	g := w.NewPendingWritesGroup()
	const n = 90
	vals := make([][]byte, n)
	for i := 0; i < n; i++ {
		vals[i] = []byte(fmt.Sprintf("rot-%03d-%s", i, strings.Repeat("z", 1024)))
		g.PendingWrites(vals[i])
	}

	positions, err := g.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, n, len(positions))
	// the group's own records are written contiguously; assert their order
	// and readability.
	assertPositionsReadBack(t, w, positions, vals)

	// the large group caused the WAL to span multiple segment files.
	assert.Greater(t, len(w.olderSegments), 0)
}

// Many producers commit and cancel their own groups concurrently; no group may
// lose or duplicate records, and every committed record must be readable by its
// returned position.
func TestPendingWritesGroup_ConcurrentProducers(t *testing.T) {
	w, _ := newGroupTestWAL(t, "wal-group-concurrent", 4*MB)
	defer destroyWAL(w)

	const producers = 16
	const recordsPerProducer = 64

	var (
		wg        sync.WaitGroup
		committed = make([][][]byte, producers)
		posSeen   = make([][]*ChunkPosition, producers)
	)

	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			g := w.NewPendingWritesGroup()
			vals := make([][]byte, recordsPerProducer)
			for i := 0; i < recordsPerProducer; i++ {
				vals[i] = []byte(fmt.Sprintf("p%02d-r%03d-%s", id, i, strings.Repeat("c", 400)))
				g.PendingWrites(vals[i])
			}
			// every other producer rolls back its whole group.
			if id%2 == 1 {
				g.ClearPendingWrites()
				return
			}
			pos, err := g.WriteAll()
			assert.Nil(t, err)
			committed[id] = vals
			posSeen[id] = pos
		}(p)
	}
	wg.Wait()

	total := 0
	for id := 0; id < producers; id += 2 {
		assert.Equal(t, recordsPerProducer, len(posSeen[id]))
		assertPositionsReadBack(t, w, posSeen[id], committed[id])
		total += recordsPerProducer
	}
	// only the even producers' records were persisted.
	assert.Equal(t, total, countForReader(t, w))
}

// A discarded or committed group must release the memory it held, and a group
// created afterwards must start empty.
func TestPendingWritesGroup_BufferReleased(t *testing.T) {
	w, _ := newGroupTestWAL(t, "wal-group-buffer-release", 8*MB)
	defer destroyWAL(w)

	g := w.NewPendingWritesGroup()
	for i := 0; i < 100; i++ {
		g.PendingWrites([]byte(strings.Repeat("m", 1024)))
	}
	assert.Equal(t, 100, g.Len())
	assert.Greater(t, g.PendingSize(), int64(0))

	g.Rollback()
	assert.Equal(t, 0, g.Len())
	assert.Equal(t, int64(0), g.PendingSize())
	// the internal buffer must have been released.
	assert.Nil(t, g.pendingWrites)

	g2 := w.NewPendingWritesGroup()
	for i := 0; i < 10; i++ {
		g2.PendingWrites([]byte(strings.Repeat("n", 1024)))
	}
	assert.Equal(t, 10, g2.Len())
	pos, err := g2.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, 10, len(pos))
	assert.Nil(t, g2.pendingWrites)
	assert.Equal(t, int64(0), g2.PendingSize())
}

// The legacy WAL-level API keeps working, and clearing it must not touch the
// independent groups' buffers (and vice versa).
func TestPendingWritesGroup_LegacyIsolation(t *testing.T) {
	w, _ := newGroupTestWAL(t, "wal-group-legacy-isolation", 8*MB)
	defer destroyWAL(w)

	// legacy buffer.
	w.PendingWrites([]byte("legacy-1"))
	w.PendingWrites([]byte("legacy-2"))

	// independent group buffer.
	g := w.NewPendingWritesGroup()
	g.PendingWrites([]byte("group-1"))

	// clearing the legacy buffer must not clear the group.
	w.ClearPendingWrites()
	assert.Equal(t, 1, g.Len())

	// the legacy buffer is now empty, so WriteAll returns no positions.
	legacyPos, err := w.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, 0, len(legacyPos))

	// committing the group works normally.
	gpos, err := g.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(gpos))
	got, err := w.Read(gpos[0])
	assert.Nil(t, err)
	assert.Equal(t, "group-1", string(got))
	assert.Equal(t, 1, countForReader(t, w))

	// clearing the group after finish must not clear the legacy buffer's
	// subsequently added records.
	w.PendingWrites([]byte("legacy-3"))
	g.ClearPendingWrites()
	legacyPos2, err := w.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, 1, len(legacyPos2))
	got, err = w.Read(legacyPos2[0])
	assert.Nil(t, err)
	assert.Equal(t, "legacy-3", string(got))
}
