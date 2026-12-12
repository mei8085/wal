package wal

import (
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func destroyWAL(wal *WAL) {
	if wal != nil {
		_ = wal.Close()
		_ = os.RemoveAll(wal.options.DirPath)
	}
}

func TestWAL_WriteALL(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-write-batch-1")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    32 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(wal)

	testWriteAllIterate(t, wal, 0, 10)
	assert.True(t, wal.IsEmpty())

	testWriteAllIterate(t, wal, 10000, 512)
	assert.False(t, wal.IsEmpty())
}

func TestWAL_Write(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-write1")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    32 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(wal)

	// write 1
	pos1, err := wal.Write([]byte("hello1"))
	assert.Nil(t, err)
	assert.NotNil(t, pos1)
	pos2, err := wal.Write([]byte("hello2"))
	assert.Nil(t, err)
	assert.NotNil(t, pos2)
	pos3, err := wal.Write([]byte("hello3"))
	assert.Nil(t, err)
	assert.NotNil(t, pos3)

	val, err := wal.Read(pos1)
	assert.Nil(t, err)
	assert.Equal(t, "hello1", string(val))
	val, err = wal.Read(pos2)
	assert.Nil(t, err)
	assert.Equal(t, "hello2", string(val))
	val, err = wal.Read(pos3)
	assert.Nil(t, err)
	assert.Equal(t, "hello3", string(val))
}

func TestWAL_Write_large(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-write2")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    32 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(wal)

	testWriteAndIterate(t, wal, 100000, 512)
}

func TestWAL_Write_large2(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-write3")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    32 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(wal)

	testWriteAndIterate(t, wal, 2000, 32*1024*3+10)
}

func TestWAL_OpenNewActiveSegment(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-new-active-segment")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    32 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(wal)

	testWriteAndIterate(t, wal, 2000, 512)
	err = wal.OpenNewActiveSegment()
	assert.Nil(t, err)

	val := strings.Repeat("wal", 100)
	for i := 0; i < 100; i++ {
		pos, err := wal.Write([]byte(val))
		assert.Nil(t, err)
		assert.NotNil(t, pos)
	}
}

func TestWAL_IsEmpty(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-is-empty")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    32 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(wal)

	assert.True(t, wal.IsEmpty())
	testWriteAndIterate(t, wal, 2000, 512)
	assert.False(t, wal.IsEmpty())
}

func TestWAL_Reader(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-wal-reader")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    32 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(wal)

	var size = 100000
	val := strings.Repeat("wal", 512)
	for i := 0; i < size; i++ {
		_, err := wal.Write([]byte(val))
		assert.Nil(t, err)
	}

	validate := func(walInner *WAL, size int) {
		var i = 0
		reader := walInner.NewReader()
		for {
			chunk, position, err := reader.Next()
			if err != nil {
				if err == io.EOF {
					break
				}
				panic(err)
			}
			assert.NotNil(t, chunk)
			assert.NotNil(t, position)
			assert.Equal(t, position.SegmentId, reader.CurrentSegmentId())
			i++
		}
		assert.Equal(t, i, size)
	}

	validate(wal, size)
	err = wal.Close()
	assert.Nil(t, err)

	wal2, err := Open(opts)
	assert.Nil(t, err)
	defer func() {
		_ = wal2.Close()
	}()
	validate(wal2, size)
}

func testWriteAllIterate(t *testing.T, wal *WAL, size, valueSize int) {
	for i := 0; i < size; i++ {
		val := strings.Repeat("wal", valueSize)
		wal.PendingWrites([]byte(val))
	}
	positions, err := wal.WriteAll()
	assert.Nil(t, err)
	assert.Equal(t, len(positions), size)

	count := 0
	reader := wal.NewReader()
	for {
		data, pos, err := reader.Next()
		if err != nil {
			break
		}
		assert.Equal(t, strings.Repeat("wal", valueSize), string(data))

		assert.Equal(t, positions[count].SegmentId, pos.SegmentId)
		assert.Equal(t, positions[count].BlockNumber, pos.BlockNumber)
		assert.Equal(t, positions[count].ChunkOffset, pos.ChunkOffset)

		count++
	}
	assert.Equal(t, len(wal.pendingWrites), 0)
}

func testWriteAndIterate(t *testing.T, wal *WAL, size int, valueSize int) {
	val := strings.Repeat("wal", valueSize)
	positions := make([]*ChunkPosition, size)
	for i := 0; i < size; i++ {
		pos, err := wal.Write([]byte(val))
		assert.Nil(t, err)
		positions[i] = pos
	}

	var count int
	// iterates all the data
	reader := wal.NewReader()
	for {
		data, pos, err := reader.Next()
		if err != nil {
			break
		}
		assert.Equal(t, val, string(data))

		assert.Equal(t, positions[count].SegmentId, pos.SegmentId)
		assert.Equal(t, positions[count].BlockNumber, pos.BlockNumber)
		assert.Equal(t, positions[count].ChunkOffset, pos.ChunkOffset)

		count++
	}
	assert.Equal(t, size, count)
}

func TestWAL_Delete(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-delete")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    32 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	testWriteAndIterate(t, wal, 2000, 512)
	assert.False(t, wal.IsEmpty())
	defer destroyWAL(wal)

	err = wal.Delete()
	assert.Nil(t, err)

	wal, err = Open(opts)
	assert.Nil(t, err)
	assert.True(t, wal.IsEmpty())
}

func TestWAL_ReaderWithStart(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-wal-reader-with-start")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".SEG",
		SegmentSize:    8 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(wal)

	_, err = wal.NewReaderWithStart(nil)
	assert.NotNil(t, err)

	reader1, err := wal.NewReaderWithStart(&ChunkPosition{SegmentId: 0, BlockNumber: 0, ChunkOffset: 100})
	assert.Nil(t, err)
	_, _, err = reader1.Next()
	assert.Equal(t, err, io.EOF)

	testWriteAndIterate(t, wal, 20000, 512)
	reader2, err := wal.NewReaderWithStart(&ChunkPosition{SegmentId: 0, BlockNumber: 0, ChunkOffset: 0})
	assert.Nil(t, err)
	_, pos2, err := reader2.Next()
	assert.Nil(t, err)
	assert.Equal(t, pos2.BlockNumber, uint32(0))
	assert.Equal(t, pos2.ChunkOffset, int64(0))

	reader3, err := wal.NewReaderWithStart(&ChunkPosition{SegmentId: 3, BlockNumber: 5, ChunkOffset: 0})
	assert.Nil(t, err)
	_, pos3, err := reader3.Next()
	assert.Nil(t, err)
	assert.Equal(t, pos3.SegmentId, uint32(3))
	assert.Equal(t, pos3.BlockNumber, uint32(5))
}

func TestWAL_RenameFileExt(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-rename-ext")
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".VLOG.1.temp",
		SegmentSize:    8 * 1024 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)
	defer destroyWAL(wal)
	testWriteAndIterate(t, wal, 20000, 512)

	err = wal.Close()
	assert.Nil(t, err)

	err = wal.RenameFileExt(".VLOG.1")
	assert.Nil(t, err)

	opts.SegmentFileExt = ".VLOG.1"
	wal2, err := Open(opts)
	assert.Nil(t, err)
	defer func() {
		_ = wal2.Close()
	}()
	for i := 0; i < 20000; i++ {
		_, err = wal2.Write([]byte(strings.Repeat("W", 512)))
		assert.Nil(t, err)
	}
}

// countFilesWithExt counts the regular files in dir whose name ends with ext.
func countFilesWithExt(t *testing.T, dir, ext string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	assert.Nil(t, err)
	count := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if strings.HasSuffix(entry.Name(), ext) {
			count++
		}
	}
	return count
}

// readAllRecords iterates the whole WAL and returns every record in order.
func readAllRecords(t *testing.T, wal *WAL) [][]byte {
	t.Helper()
	var records [][]byte
	reader := wal.NewReader()
	for {
		data, _, err := reader.Next()
		if err == io.EOF {
			break
		}
		assert.Nil(t, err)
		records = append(records, data)
	}
	return records
}

// TestWAL_RenameFileExt_Migration verifies that switching the segment file
// extension migrates both the active segment and the sealed segments, and that
// no segment file with the old extension is left behind. The migrated WAL must
// survive several segment rotations, a reopen and further appends while keeping
// the exact same number and content of records.
func TestWAL_RenameFileExt_Migration(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-rename-ext-migration")
	defer os.RemoveAll(dir)

	oldExt := ".VLOG.1.temp"
	newExt := ".VLOG.1"
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: oldExt,
		// a small segment size forces rotations while writing.
		SegmentSize: 64 * 1024,
	}

	// 1. open the WAL and write records until at least 3 rotations happened,
	// so that there are several sealed segments plus one active segment.
	wal, err := Open(opts)
	assert.Nil(t, err)

	initialCount := 1000
	originalValues := make([][]byte, initialCount)
	for i := 0; i < initialCount; i++ {
		val := []byte(fmt.Sprintf("wal-record-%08d", i))
		val = append(val, make([]byte, 512-len(val))...)
		originalValues[i] = val
		_, err = wal.Write(val)
		assert.Nil(t, err)
	}
	assert.GreaterOrEqual(t, wal.ActiveSegmentID(), SegmentID(initialSegmentFileID+3))

	// 2. migrate the extension while the WAL is still open.
	err = wal.RenameFileExt(newExt)
	assert.Nil(t, err)
	assert.Equal(t, newExt, wal.options.SegmentFileExt)

	// every on-disk segment must carry the new extension already.
	assert.Equal(t, 0, countFilesWithExt(t, dir, oldExt))
	assert.GreaterOrEqual(t, countFilesWithExt(t, dir, newExt), 4)

	// all original records must still be fully readable through the open WAL.
	records := readAllRecords(t, wal)
	assert.Equal(t, initialCount, len(records))
	for i, record := range records {
		assert.Equal(t, originalValues[i], record)
	}

	// 3. keep appending to the migrated WAL, forcing more rotations.
	appendedCount := 500
	for i := 0; i < appendedCount; i++ {
		val := []byte(fmt.Sprintf("new-record-%08d", i))
		val = append(val, make([]byte, 512-len(val))...)
		_, err = wal.Write(val)
		assert.Nil(t, err)
	}

	// close and reopen with the new extension, simulating a process restart.
	err = wal.Close()
	assert.Nil(t, err)
	assert.Equal(t, 0, countFilesWithExt(t, dir, oldExt))

	opts.SegmentFileExt = newExt
	wal2, err := Open(opts)
	assert.Nil(t, err)

	// 4. append more records after the reopen.
	reopenCount := 300
	for i := 0; i < reopenCount; i++ {
		val := []byte(fmt.Sprintf("reopen-record-%08d", i))
		val = append(val, make([]byte, 512-len(val))...)
		_, err = wal2.Write(val)
		assert.Nil(t, err)
	}

	// 5. the full history must be intact: exact count and content.
	totalCount := initialCount + appendedCount + reopenCount
	allRecords := readAllRecords(t, wal2)
	assert.Equal(t, totalCount, len(allRecords))
	for i := 0; i < initialCount; i++ {
		assert.Equal(t, originalValues[i], allRecords[i])
	}
	for i := 0; i < appendedCount; i++ {
		expected := []byte(fmt.Sprintf("new-record-%08d", i))
		expected = append(expected, make([]byte, 512-len(expected))...)
		assert.Equal(t, expected, allRecords[initialCount+i])
	}
	for i := 0; i < reopenCount; i++ {
		expected := []byte(fmt.Sprintf("reopen-record-%08d", i))
		expected = append(expected, make([]byte, 512-len(expected))...)
		assert.Equal(t, expected, allRecords[initialCount+appendedCount+i])
	}

	// 6. no segment file with the old extension must be left on disk.
	assert.Equal(t, 0, countFilesWithExt(t, dir, oldExt))
	assert.GreaterOrEqual(t, countFilesWithExt(t, dir, newExt), 4)

	err = wal2.Close()
	assert.Nil(t, err)
	assert.Equal(t, 0, countFilesWithExt(t, dir, oldExt))
}

// TestWAL_RenameFileExt_ClosedWAL verifies the extension migration after the
// WAL has been closed, including several sealed segments, and that a reopen
// with the new extension reads every previously written record.
func TestWAL_RenameFileExt_ClosedWAL(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-rename-ext-closed")
	defer os.RemoveAll(dir)

	oldExt := ".SEG.temp"
	newExt := ".SEG"
	opts := Options{
		DirPath:        dir,
		SegmentFileExt: oldExt,
		SegmentSize:    64 * 1024,
	}

	wal, err := Open(opts)
	assert.Nil(t, err)

	total := 800
	for i := 0; i < total; i++ {
		val := []byte(fmt.Sprintf("closed-wal-%08d", i))
		val = append(val, make([]byte, 512-len(val))...)
		_, err = wal.Write(val)
		assert.Nil(t, err)
	}
	// guarantee that more than one sealed segment exists.
	assert.GreaterOrEqual(t, wal.ActiveSegmentID(), SegmentID(initialSegmentFileID+3))
	assert.Equal(t, 0, countFilesWithExt(t, dir, newExt))

	err = wal.Close()
	assert.Nil(t, err)

	// migrate while the WAL is closed.
	err = wal.RenameFileExt(newExt)
	assert.Nil(t, err)
	assert.Equal(t, 0, countFilesWithExt(t, dir, oldExt))
	assert.GreaterOrEqual(t, countFilesWithExt(t, dir, newExt), 4)

	// reopen with the new extension and verify the full history.
	opts.SegmentFileExt = newExt
	wal2, err := Open(opts)
	assert.Nil(t, err)
	records := readAllRecords(t, wal2)
	assert.Equal(t, total, len(records))
	for i, record := range records {
		expected := []byte(fmt.Sprintf("closed-wal-%08d", i))
		expected = append(expected, make([]byte, 512-len(expected))...)
		assert.Equal(t, expected, record)
	}
	err = wal2.Close()
	assert.Nil(t, err)
	assert.Equal(t, 0, countFilesWithExt(t, dir, oldExt))
}

// TestWAL_RenameFileExt_RepeatedAndDelete verifies that renaming multiple
// times keeps all segments on the latest extension and that Delete still
// removes every file after a migration.
func TestWAL_RenameFileExt_RepeatedAndDelete(t *testing.T) {
	dir, _ := os.MkdirTemp("", "wal-test-rename-ext-repeat")
	defer os.RemoveAll(dir)

	opts := Options{
		DirPath:        dir,
		SegmentFileExt: ".a",
		SegmentSize:    64 * 1024,
	}
	wal, err := Open(opts)
	assert.Nil(t, err)

	for i := 0; i < 600; i++ {
		val := []byte(fmt.Sprintf("repeat-%08d", i))
		val = append(val, make([]byte, 512-len(val))...)
		_, err = wal.Write(val)
		assert.Nil(t, err)
	}
	assert.GreaterOrEqual(t, wal.ActiveSegmentID(), SegmentID(initialSegmentFileID+3))

	assert.Nil(t, wal.RenameFileExt(".b"))
	assert.Equal(t, 0, countFilesWithExt(t, dir, ".a"))
	assert.GreaterOrEqual(t, countFilesWithExt(t, dir, ".b"), 4)

	// renaming to the same extension is a no-op.
	assert.Nil(t, wal.RenameFileExt(".b"))

	assert.Nil(t, wal.RenameFileExt(".c"))
	assert.Equal(t, 0, countFilesWithExt(t, dir, ".a"))
	assert.Equal(t, 0, countFilesWithExt(t, dir, ".b"))
	assert.GreaterOrEqual(t, countFilesWithExt(t, dir, ".c"), 4)

	// records remain readable after repeated migrations.
	records := readAllRecords(t, wal)
	assert.Equal(t, 600, len(records))

	// Delete must remove every migrated segment file.
	assert.Nil(t, wal.Delete())
	assert.Equal(t, 0, countFilesWithExt(t, dir, ".a"))
	assert.Equal(t, 0, countFilesWithExt(t, dir, ".b"))
	assert.Equal(t, 0, countFilesWithExt(t, dir, ".c"))
}
