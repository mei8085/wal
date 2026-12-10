# wal
Write Ahead Log for LSM or bitcask storage.

## Key Features
* Disk based, support large data volume
* Append only write, high performance
* Fast read, one disk seek to retrieve any value
* Support batch write, all data in a batch will be written in a single disk seek
* Iterate all data in wal with `NewReader` function
* Extremely fast read
* Support concurrent write and read, all functions are thread safe

## Design Overview

![wal-logo.png](https://s2.loli.net/2025/01/12/SF9vThRkAObm4WD.png)

## Format

**Format of a single segment file:**

```
       +-----+-------------+--+----+----------+------+-- ... ----+
 File  | r0  |      r1     |P | r2 |    r3    |  r4  |           |
       +-----+-------------+--+----+----------+------+-- ... ----+
       |<---- BlockSize ----->|<---- BlockSize ----->|

  rn = variable size records
  P = Padding
  BlockSize = 32KB
```

**Format of a single record:**

```
+----------+-------------+-----------+--- ... ---+
| CRC (4B) | Length (2B) | Type (1B) |  Payload  |
+----------+-------------+-----------+--- ... ---+

CRC = 32-bit hash computed over the payload using CRC
Length = Length of the payload data
Type = Type of record
       (FullType, FirstType, MiddleType, LastType)
       The type is used to group a bunch of records together to represent
       blocks that are larger than BlockSize
Payload = Byte stream as long as specified by the payload size
```

## Getting Started

```go
func main() {
	wal, _ := wal.Open(wal.DefaultOptions)
	// write some data
	chunkPosition, _ := wal.Write([]byte("some data 1"))
	// read by the position
	val, _ := wal.Read(chunkPosition)
	fmt.Println(string(val))

	wal.Write([]byte("some data 2"))
	wal.Write([]byte("some data 3"))

	// iterate all data in wal
	reader := wal.NewReader()
	for {
		val, pos, err := reader.Next()
		if err == io.EOF {
			break
		}
		fmt.Println(string(val))
		fmt.Println(pos) // get position of the data for next read
	}
}

```

## Independent batch writes

`WAL.PendingWrites` / `WAL.WriteAll` buffer their records in a single shared
buffer on the `WAL`. When several producers use the same WAL concurrently, one
producer committing or clearing its batch can therefore commit, delete, or
otherwise disturb the records another producer has buffered but not committed
yet.

Use a **pending writes group** (a pending commit group) to give each producer
its own, completely independent batch:

```go
// each producer owns its own group; groups share only the WAL itself.
group := wal.NewPendingWritesGroup()
defer group.Rollback() // discards only this group's records

group.PendingWrites([]byte("record a"))
group.PendingWrites([]byte("record b"))

// commit this group only; other groups are unaffected.
positions, err := group.WriteAll()
// positions has exactly one entry per record, in the order they were added;
// each position can be passed to wal.Read.

// Rolling back / clearing one group never deletes or commits the records
// buffered by another group.
```

Key guarantees:

- Buffers are per-group, so cancelling (`ClearPendingWrites`/`Rollback`/
`Cancel`) or committing one group never touches another group's content.
- `WriteAll`/`Commit` returns one persistent `ChunkPosition` per input record,
  in input order, even when a record spans multiple 32KB blocks or the batch
  forces a segment rotation. Records replay in the same order after reopening
  the WAL.
- A group is one-shot: after it is committed or discarded, repeated
  `WriteAll`/`Rollback` calls are no-ops and append no new persistent records.
- The buffer held by a finished group is released immediately.
- A single group is still bounded by one segment (`ErrPendingSizeTooLarge`),
  matching the original batch semantics.
