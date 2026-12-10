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

## Point-in-time replay view

`NewReader` iterates the WAL's *live* segment files, so while data keeps being
appended (and segments rotated) the records it returns depend on when iteration
happens. When you need a stable snapshot, use `NewReplayView`:

```go
// The view contains exactly the records fully present at this instant.
view, _ := wal.NewReplayView()
defer view.Close()

// appends and segment rotation that happen afterwards are invisible
wal.Write([]byte("later record"))

for {
	val, pos, err := view.Next()
	if err == io.EOF {
		break
	}
	fmt.Println(string(val))
	// pos stays addressable: wal.Read(pos) returns the same record content
}
```

The view opens its own read-only segment descriptors and freezes each segment's
size at creation time, so:

- only records that were completely present when the view was created are ever
  returned, regardless of when iteration starts;
- later appends and segment rotation cannot change what the view iterates,
  while writes to the WAL keep progressing;
- the returned `ChunkPosition` values remain valid and address the same record
  content;
- `Close` releases every descriptor the view holds (it is a no-op for a regular
  `NewReader`, whose files are owned by the WAL).
