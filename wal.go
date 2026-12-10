package wal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	initialSegmentFileID = 1
)

var (
	ErrValueTooLarge       = errors.New("the data size can't larger than segment size")
	ErrPendingSizeTooLarge = errors.New("the upper bound of pendingWrites can't larger than segment size")
)

// WAL represents a Write-Ahead Log structure that provides durability
// and fault-tolerance for incoming writes.
// It consists of an activeSegment, which is the current segment file
// used for new incoming writes, and olderSegments,
// which is a map of segment files used for read operations.
//
// The options field stores various configuration options for the WAL.
//
// The mu sync.RWMutex is used for concurrent access to the WAL data structure,
// ensuring safe access and modification.
type WAL struct {
	activeSegment *segment               // active segment file, used for new incoming writes.
	olderSegments map[SegmentID]*segment // older segment files, only used for read.
	options       Options
	mu            sync.RWMutex
	bytesWrite    uint32
	renameIds     []SegmentID
	// pendingWrites/pendingSize/pendingWritesLock back the WAL-level (legacy)
	// batch API (PendingWrites/WriteAll/ClearPendingWrites). This buffer is
	// shared by all callers, so independent producers should use a
	// PendingWritesGroup instead.
	pendingWrites     [][]byte
	pendingSize       int64
	pendingWritesLock sync.Mutex
	closeC            chan struct{}
	syncTicker        *time.Ticker
}

// Reader represents a reader for the WAL.
// It consists of segmentReaders, which is a slice of segmentReader
// structures sorted by segment id,
// and currentReader, which is the index of the current segmentReader in the slice.
//
// The currentReader field is used to iterate over the segmentReaders slice.
type Reader struct {
	segmentReaders []*segmentReader
	currentReader  int
}

// Open opens a WAL with the given options.
// It will create the directory if not exists, and open all segment files in the directory.
// If there is no segment file in the directory, it will create a new one.
func Open(options Options) (*WAL, error) {
	if !strings.HasPrefix(options.SegmentFileExt, ".") {
		return nil, fmt.Errorf("segment file extension must start with '.'")
	}
	wal := &WAL{
		options:       options,
		olderSegments: make(map[SegmentID]*segment),
		pendingWrites: make([][]byte, 0),
		closeC:        make(chan struct{}),
	}

	// create the directory if not exists.
	if err := os.MkdirAll(options.DirPath, os.ModePerm); err != nil {
		return nil, err
	}

	// iterate the dir and open all segment files.
	entries, err := os.ReadDir(options.DirPath)
	if err != nil {
		return nil, err
	}

	// get all segment file ids.
	var segmentIDs []int
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		var id int
		_, err := fmt.Sscanf(entry.Name(), "%d"+options.SegmentFileExt, &id)
		if err != nil {
			continue
		}
		segmentIDs = append(segmentIDs, id)
	}

	// empty directory, just initialize a new segment file.
	if len(segmentIDs) == 0 {
		segment, err := openSegmentFile(options.DirPath, options.SegmentFileExt,
			initialSegmentFileID)
		if err != nil {
			return nil, err
		}
		wal.activeSegment = segment
	} else {
		// open the segment files in order, get the max one as the active segment file.
		sort.Ints(segmentIDs)

		for i, segId := range segmentIDs {
			segment, err := openSegmentFile(options.DirPath, options.SegmentFileExt,
				uint32(segId))
			if err != nil {
				return nil, err
			}
			if i == len(segmentIDs)-1 {
				wal.activeSegment = segment
			} else {
				wal.olderSegments[segment.id] = segment
			}
		}
	}

	// only start the sync operation if the SyncInterval is greater than 0.
	if wal.options.SyncInterval > 0 {
		wal.syncTicker = time.NewTicker(wal.options.SyncInterval)
		go func() {
			for {
				select {
				case <-wal.syncTicker.C:
					_ = wal.Sync()
				case <-wal.closeC:
					wal.syncTicker.Stop()
					return
				}
			}
		}()
	}

	return wal, nil
}

// SegmentFileName returns the file name of a segment file.
func SegmentFileName(dirPath string, extName string, id SegmentID) string {
	return filepath.Join(dirPath, fmt.Sprintf("%09d"+extName, id))
}

// OpenNewActiveSegment opens a new segment file
// and sets it as the active segment file.
// It is used when even the active segment file is not full,
// but the user wants to create a new segment file.
//
// It is now used by Merge operation of rosedb, not a common usage for most users.
func (wal *WAL) OpenNewActiveSegment() error {
	wal.mu.Lock()
	defer wal.mu.Unlock()
	// sync the active segment file.
	if err := wal.activeSegment.Sync(); err != nil {
		return err
	}
	// create a new segment file and set it as the active one.
	segment, err := openSegmentFile(wal.options.DirPath, wal.options.SegmentFileExt,
		wal.activeSegment.id+1)
	if err != nil {
		return err
	}
	wal.olderSegments[wal.activeSegment.id] = wal.activeSegment
	wal.activeSegment = segment
	return nil
}

// ActiveSegmentID returns the id of the active segment file.
func (wal *WAL) ActiveSegmentID() SegmentID {
	wal.mu.RLock()
	defer wal.mu.RUnlock()

	return wal.activeSegment.id
}

// IsEmpty returns whether the WAL is empty.
// Only there is only one empty active segment file, which means the WAL is empty.
func (wal *WAL) IsEmpty() bool {
	wal.mu.RLock()
	defer wal.mu.RUnlock()

	return len(wal.olderSegments) == 0 && wal.activeSegment.Size() == 0
}

// SetIsStartupTraversal This is only used if the WAL is during startup traversal.
// Such as rosedb/lotusdb startup, so it's not a common usage for most users.
// And notice that if you set it to true, only one reader can read the data from the WAL
// (Single Thread).
func (wal *WAL) SetIsStartupTraversal(v bool) {
	for _, seg := range wal.olderSegments {
		seg.isStartupTraversal = v
	}
	wal.activeSegment.isStartupTraversal = v
}

// NewReaderWithMax returns a new reader for the WAL,
// and the reader will only read the data from the segment file
// whose id is less than or equal to the given segId.
//
// It is now used by the Merge operation of rosedb, not a common usage for most users.
func (wal *WAL) NewReaderWithMax(segId SegmentID) *Reader {
	wal.mu.RLock()
	defer wal.mu.RUnlock()

	// get all segment readers.
	var segmentReaders []*segmentReader
	for _, segment := range wal.olderSegments {
		if segId == 0 || segment.id <= segId {
			reader := segment.NewReader()
			segmentReaders = append(segmentReaders, reader)
		}
	}
	if segId == 0 || wal.activeSegment.id <= segId {
		reader := wal.activeSegment.NewReader()
		segmentReaders = append(segmentReaders, reader)
	}

	// sort the segment readers by segment id.
	sort.Slice(segmentReaders, func(i, j int) bool {
		return segmentReaders[i].segment.id < segmentReaders[j].segment.id
	})

	return &Reader{
		segmentReaders: segmentReaders,
		currentReader:  0,
	}
}

// NewReaderWithStart returns a new reader for the WAL,
// and the reader will only read the data from the segment file
// whose position is greater than or equal to the given position.
func (wal *WAL) NewReaderWithStart(startPos *ChunkPosition) (*Reader, error) {
	if startPos == nil {
		return nil, errors.New("start position is nil")
	}
	wal.mu.RLock()
	defer wal.mu.RUnlock()

	reader := wal.NewReader()
	for {
		// skip the segment readers whose id is less than the given position's segment id.
		if reader.CurrentSegmentId() < startPos.SegmentId {
			reader.SkipCurrentSegment()
			continue
		}
		// skip the chunk whose position is less than the given position.
		currentPos := reader.CurrentChunkPosition()
		if currentPos.BlockNumber >= startPos.BlockNumber &&
			currentPos.ChunkOffset >= startPos.ChunkOffset {
			break
		}
		// call Next to find again.
		if _, _, err := reader.Next(); err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
	}
	return reader, nil
}

// NewReader returns a new reader for the WAL.
// It will iterate all segment files and read all data from them.
func (wal *WAL) NewReader() *Reader {
	return wal.NewReaderWithMax(0)
}

// Next returns the next chunk data and its position in the WAL.
// If there is no data, io.EOF will be returned.
//
// The position can be used to read the data from the segment file.
func (r *Reader) Next() ([]byte, *ChunkPosition, error) {
	if r.currentReader >= len(r.segmentReaders) {
		return nil, nil, io.EOF
	}

	data, position, err := r.segmentReaders[r.currentReader].Next()
	if err == io.EOF {
		r.currentReader++
		return r.Next()
	}
	return data, position, err
}

// SkipCurrentSegment skips the current segment file
// when reading the WAL.
//
// It is now used by the Merge operation of rosedb, not a common usage for most users.
func (r *Reader) SkipCurrentSegment() {
	r.currentReader++
}

// CurrentSegmentId returns the id of the current segment file
// when reading the WAL.
func (r *Reader) CurrentSegmentId() SegmentID {
	return r.segmentReaders[r.currentReader].segment.id
}

// CurrentChunkPosition returns the position of the current chunk data
func (r *Reader) CurrentChunkPosition() *ChunkPosition {
	reader := r.segmentReaders[r.currentReader]
	return &ChunkPosition{
		SegmentId:   reader.segment.id,
		BlockNumber: reader.blockNumber,
		ChunkOffset: reader.chunkOffset,
	}
}

// ClearPendingWrites clear the pending writes buffered through the WAL-level
// (legacy) API and reset pendingSize. Pending writes that belong to an
// independent PendingWritesGroup are never touched.
func (wal *WAL) ClearPendingWrites() {
	wal.pendingWritesLock.Lock()
	defer wal.pendingWritesLock.Unlock()

	wal.pendingSize = 0
	// release the backing buffer instead of keeping it around.
	wal.pendingWrites = nil
}

// PendingWrites add data to the WAL-level (legacy) pending buffer and wait for
// a batch write.
// If the data in pendingWrites exceeds the size of one segment,
// WriteAll will return a 'ErrPendingSizeTooLarge' error and clear it.
//
// The WAL-level pending buffer is shared by every caller of this method, so a
// producer that cancels its batch may drop writes buffered by another producer.
// Concurrent independent producers should use a PendingWritesGroup obtained
// from NewPendingWritesGroup instead.
func (wal *WAL) PendingWrites(data []byte) {
	wal.pendingWritesLock.Lock()
	defer wal.pendingWritesLock.Unlock()

	size := wal.maxDataWriteSize(int64(len(data)))
	wal.pendingSize += size
	wal.pendingWrites = append(wal.pendingWrites, data)
}

// PendingWritesGroup is an isolated, producer-owned batch of pending writes.
//
// Each group buffers its records independently, so several producers can
// accumulate writes on the same WAL concurrently without interfering with each
// other: committing or cancelling one group never commits, deletes, or otherwise
// affects the content buffered by another group.
//
// A group is one-shot. Calling WriteAll appends exactly the records added to
// that group, in the same order they were added, and returns one ChunkPosition
// per record ("persistent record positions"). Calling ClearPendingWrites
// (Rollback/Cancel) discards only that group's records. Once a group has been
// finished by either operation, further operations on it are no-ops: they
// never append new records. The memory held by a finished group is released
// immediately.
//
// All methods are safe for concurrent use, and different groups never share
// any state other than the WAL itself (commit serialization is handled by the
// WAL).
type PendingWritesGroup struct {
	wal *WAL

	mu            sync.Mutex
	pendingWrites [][]byte
	pendingSize   int64
	finished      bool
}

// PendingGroup is an alias for PendingWritesGroup.
type PendingGroup = PendingWritesGroup

// PendingCommitGroup is an alias for PendingWritesGroup. A "pending commit
// group" is an independent batch of records that is committed together.
type PendingCommitGroup = PendingWritesGroup

// NewPendingWritesGroup creates a new, empty pending writes group owned by
// this WAL. Records added to the group stay buffered until WriteAll commits
// them or ClearPendingWrites discards them.
func (wal *WAL) NewPendingWritesGroup() *PendingWritesGroup {
	return &PendingWritesGroup{wal: wal}
}

// NewPendingGroup is an alias for NewPendingWritesGroup.
func (wal *WAL) NewPendingGroup() *PendingWritesGroup {
	return wal.NewPendingWritesGroup()
}

// NewPendingCommitGroup is an alias for NewPendingWritesGroup.
func (wal *WAL) NewPendingCommitGroup() *PendingWritesGroup {
	return wal.NewPendingWritesGroup()
}

// NewPendingGroup is a package-level alias for NewPendingWritesGroup, so it
// reads naturally as wal.NewPendingGroup(wal).
func NewPendingGroup(wal *WAL) *PendingWritesGroup {
	return wal.NewPendingWritesGroup()
}

// WriteBatch appends data to the WAL as one independent batch and returns one
// persistent position per record, in input order. It is a convenience wrapper
// around a fresh PendingWritesGroup: it never touches the WAL-level pending
// buffer, and it is safe to call from several producers concurrently because
// each call owns its own buffer. If the total size exceeds one segment,
// ErrPendingSizeTooLarge is returned and nothing is written.
func (wal *WAL) WriteBatch(data [][]byte) ([]*ChunkPosition, error) {
	g := wal.NewPendingWritesGroup()
	for _, d := range data {
		g.PendingWrites(d)
	}
	return g.WriteAll()
}

// PendingWrites adds data to this group's buffer. The data is neither
// persisted nor visible to readers until WriteAll is called. Writing into a
// group that has already finished is ignored.
func (g *PendingWritesGroup) PendingWrites(data []byte) {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.finished {
		return
	}
	g.pendingSize += g.wal.maxDataWriteSize(int64(len(data)))
	g.pendingWrites = append(g.pendingWrites, data)
}

// Add is an alias for PendingWrites.
func (g *PendingWritesGroup) Add(data []byte) {
	g.PendingWrites(data)
}

// Append is an alias for PendingWrites.
func (g *PendingWritesGroup) Append(data []byte) {
	g.PendingWrites(data)
}

// WriteAll appends all records buffered in this group to the WAL and returns
// their persistent positions, one per record, in the same order the records
// were added to the group. The group is finished afterwards, and its buffer is
// released.
//
// Records from different groups are appended in separate, serialized WAL
// writes, but records of one group are always written contiguously and in
// order. Calling WriteAll on an already finished group is a no-op and returns
// an empty position slice without appending anything.
//
// An empty group produces no records and no positions.
// If the total size of the buffered records is larger than one segment,
// ErrPendingSizeTooLarge is returned (the group is still finished).
func (g *PendingWritesGroup) WriteAll() ([]*ChunkPosition, error) {
	return g.commit()
}

// Commit is an alias for WriteAll.
func (g *PendingWritesGroup) Commit() ([]*ChunkPosition, error) {
	return g.commit()
}

func (g *PendingWritesGroup) commit() ([]*ChunkPosition, error) {
	g.mu.Lock()
	if g.finished {
		g.mu.Unlock()
		return make([]*ChunkPosition, 0), nil
	}
	// finish the group and detach its buffer: the group is one-shot, and the
	// buffered data must not be writable through this group anymore.
	data := g.pendingWrites
	size := g.pendingSize
	g.pendingWrites = nil
	g.pendingSize = 0
	g.finished = true
	g.mu.Unlock()

	if len(data) == 0 {
		return make([]*ChunkPosition, 0), nil
	}
	return g.wal.writeAllPending(data, size)
}

// ClearPendingWrites discards every record buffered in this group without
// writing anything to the WAL. Only this group's buffer is cleared; pending
// writes owned by other groups (or by the WAL-level API) are left untouched.
//
// The group is finished afterwards and its buffer is released. Calling it on
// an already finished group is a no-op.
func (g *PendingWritesGroup) ClearPendingWrites() {
	g.mu.Lock()
	defer g.mu.Unlock()

	if g.finished {
		return
	}
	g.pendingWrites = nil
	g.pendingSize = 0
	g.finished = true
}

// Rollback is an alias for ClearPendingWrites.
func (g *PendingWritesGroup) Rollback() {
	g.ClearPendingWrites()
}

// Cancel is an alias for ClearPendingWrites.
func (g *PendingWritesGroup) Cancel() {
	g.ClearPendingWrites()
}

// Finished reports whether the group has been committed or discarded.
func (g *PendingWritesGroup) Finished() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.finished
}

// Len returns the number of records currently buffered in the group. After a
// group is finished, Len returns 0 because its buffer has been released.
func (g *PendingWritesGroup) Len() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.pendingWrites)
}

// PendingSize returns the estimated on-disk size of the records currently
// buffered in the group.
func (g *PendingWritesGroup) PendingSize() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pendingSize
}

// writeAllPending appends a batch of records to the active segment file,
// rotating the active segment first if the batch does not fit. The returned
// positions correspond one-to-one with the input records, in input order.
//
// The batch is written while holding wal.mu, so batches from different
// PendingWritesGroups are fully serialized and never interleave inside a
// segment write.
func (wal *WAL) writeAllPending(data [][]byte, size int64) ([]*ChunkPosition, error) {
	wal.mu.Lock()
	defer wal.mu.Unlock()

	return wal.writeAllLocked(data, size)
}

// writeAllLocked appends a detached batch to the active segment file.
// The caller must hold wal.mu.
func (wal *WAL) writeAllLocked(data [][]byte, size int64) ([]*ChunkPosition, error) {
	if len(data) == 0 {
		return make([]*ChunkPosition, 0), nil
	}

	// the segment may have been closed by Close/Delete.
	if wal.activeSegment == nil || wal.activeSegment.closed {
		return nil, ErrClosed
	}

	// if the pending size is still larger than segment size, return error
	if size > wal.options.SegmentSize {
		return nil, ErrPendingSizeTooLarge
	}

	// if the active segment file is full, sync it and create a new one.
	if wal.activeSegment.Size()+size > wal.options.SegmentSize {
		if err := wal.rotateActiveSegment(); err != nil {
			return nil, err
		}
	}

	// write all data to the active segment file.
	return wal.activeSegment.writeAll(data)
}

// rotateActiveSegment create a new segment file and replace the activeSegment.
func (wal *WAL) rotateActiveSegment() error {
	if err := wal.activeSegment.Sync(); err != nil {
		return err
	}
	wal.bytesWrite = 0
	segment, err := openSegmentFile(wal.options.DirPath, wal.options.SegmentFileExt,
		wal.activeSegment.id+1)
	if err != nil {
		return err
	}
	wal.olderSegments[wal.activeSegment.id] = wal.activeSegment
	wal.activeSegment = segment
	return nil
}

// WriteAll write wal.pendingWrites to WAL and then clear pendingWrites,
// it will not sync the segment file based on wal.options, you should call Sync() manually.
//
// The WAL-level pending buffer is shared, so concurrent producers that need
// independent batches should use PendingWritesGroup instead.
func (wal *WAL) WriteAll() ([]*ChunkPosition, error) {
	wal.pendingWritesLock.Lock()
	if len(wal.pendingWrites) == 0 {
		wal.pendingWritesLock.Unlock()
		return make([]*ChunkPosition, 0), nil
	}
	// detach the shared buffer so that writes appended by other producers
	// while this batch is being written are not silently discarded.
	data := wal.pendingWrites
	size := wal.pendingSize
	wal.pendingWrites = nil
	wal.pendingSize = 0
	wal.pendingWritesLock.Unlock()

	wal.mu.Lock()
	defer wal.mu.Unlock()

	// write all data to the active segment file.
	return wal.writeAllLocked(data, size)
}

// Write writes the data to the WAL.
// Actually, it writes the data to the active segment file.
// It returns the position of the data in the WAL, and an error if any.
func (wal *WAL) Write(data []byte) (*ChunkPosition, error) {
	wal.mu.Lock()
	defer wal.mu.Unlock()
	if int64(len(data))+chunkHeaderSize > wal.options.SegmentSize {
		return nil, ErrValueTooLarge
	}
	// if the active segment file is full, sync it and create a new one.
	if wal.isFull(int64(len(data))) {
		if err := wal.rotateActiveSegment(); err != nil {
			return nil, err
		}
	}

	// write the data to the active segment file.
	position, err := wal.activeSegment.Write(data)
	if err != nil {
		return nil, err
	}

	// update the bytesWrite field.
	wal.bytesWrite += position.ChunkSize

	// sync the active segment file if needed.
	var needSync = wal.options.Sync
	if !needSync && wal.options.BytesPerSync > 0 {
		needSync = wal.bytesWrite >= wal.options.BytesPerSync
	}
	if needSync {
		if err := wal.activeSegment.Sync(); err != nil {
			return nil, err
		}
		wal.bytesWrite = 0
	}

	return position, nil
}

// Read reads the data from the WAL according to the given position.
func (wal *WAL) Read(pos *ChunkPosition) ([]byte, error) {
	wal.mu.RLock()
	defer wal.mu.RUnlock()

	// find the segment file according to the position.
	var segment *segment
	if pos.SegmentId == wal.activeSegment.id {
		segment = wal.activeSegment
	} else {
		segment = wal.olderSegments[pos.SegmentId]
	}

	if segment == nil {
		return nil, fmt.Errorf("segment file %d%s not found", pos.SegmentId, wal.options.SegmentFileExt)
	}

	// read the data from the segment file.
	return segment.Read(pos.BlockNumber, pos.ChunkOffset)
}

// Close closes the WAL.
func (wal *WAL) Close() error {
	wal.mu.Lock()
	defer wal.mu.Unlock()

	select {
	case <-wal.closeC:
		// channel is already closed
	default:
		close(wal.closeC)
	}

	// close all segment files.
	for _, segment := range wal.olderSegments {
		if err := segment.Close(); err != nil {
			return err
		}
		wal.renameIds = append(wal.renameIds, segment.id)
	}
	wal.olderSegments = nil

	wal.renameIds = append(wal.renameIds, wal.activeSegment.id)
	// close the active segment file.
	return wal.activeSegment.Close()
}

// Delete deletes all segment files of the WAL.
func (wal *WAL) Delete() error {
	wal.mu.Lock()
	defer wal.mu.Unlock()

	// delete all segment files.
	for _, segment := range wal.olderSegments {
		if err := segment.Remove(); err != nil {
			return err
		}
	}
	wal.olderSegments = nil

	// delete the active segment file.
	return wal.activeSegment.Remove()
}

// Sync syncs the active segment file to stable storage like disk.
func (wal *WAL) Sync() error {
	wal.mu.Lock()
	defer wal.mu.Unlock()

	return wal.activeSegment.Sync()
}

// RenameFileExt renames all segment files' extension name.
// It is now used by the Merge operation of loutsdb, not a common usage for most users.
func (wal *WAL) RenameFileExt(ext string) error {
	if !strings.HasPrefix(ext, ".") {
		return fmt.Errorf("segment file extension must start with '.'")
	}
	wal.mu.Lock()
	defer wal.mu.Unlock()

	renameFile := func(id SegmentID) error {
		oldName := SegmentFileName(wal.options.DirPath, wal.options.SegmentFileExt, id)
		newName := SegmentFileName(wal.options.DirPath, ext, id)
		return os.Rename(oldName, newName)
	}

	for _, id := range wal.renameIds {
		if err := renameFile(id); err != nil {
			return err
		}
	}

	wal.options.SegmentFileExt = ext
	return nil
}

func (wal *WAL) isFull(delta int64) bool {
	return wal.activeSegment.Size()+wal.maxDataWriteSize(delta) > wal.options.SegmentSize
}

// maxDataWriteSize calculate the possible maximum size.
// the maximum size = max padding + (num_block + 1) * headerSize + dataSize
func (wal *WAL) maxDataWriteSize(size int64) int64 {
	return chunkHeaderSize + size + (size/blockSize+1)*chunkHeaderSize
}
