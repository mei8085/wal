# `wal`
[![GoDoc](https://godoc.org/github.com/tidwall/wal?status.svg)](https://godoc.org/github.com/tidwall/wal)

A simple and fast write ahead log for Go.

## Features

- High durability
- Fast operations
- Monotonic indexes
- Batch writes
- Log truncation from front or back.

## Getting Started

### Installing

To start using `wal`, install Go and run `go get`:

```sh
$ go get -u github.com/tidwall/wal
```

This will retrieve the library.

### Example

```go
// open a new log file
log, err := wal.Open("mylog", nil)

// write some entries
err = log.Write(1, []byte("first entry"))
err = log.Write(2, []byte("second entry"))
err = log.Write(3, []byte("third entry"))

// read an entry
data, err := log.Read(1)
println(string(data))  // output: first entry

// close the log
err = log.Close()
```

Batch writes:

```go

// write three entries as a batch
batch := new(wal.Batch)
batch.Write(1, []byte("first entry"))
batch.Write(2, []byte("second entry"))
batch.Write(3, []byte("third entry"))

err = log.WriteBatch(batch)
```

Truncating:

```go
// write some entries
err = log.Write(1, []byte("first entry"))
...
err = log.Write(1000, []byte("thousandth entry"))

// truncate the log from index starting 350 and ending with 950.
err = log.TruncateFront(350)
err = log.TruncateBack(950)
```

### Replication read leases

When a replication follower is slowly reading a historical range, a prefix
truncate on the writer can remove segments that the follower has not read yet,
causing `Read` to return `ErrNotFound` for the tail of the range. A
**replication read lease** pins an inclusive index range for a bounded time:

```go
// Pin entries [100, 1000] for at most 30 seconds while the follower
// streams the range.
lease, err := log.AcquireLease(100, 1000, 30*time.Second)
if err != nil {
    return err
}
defer lease.Release() // or lease.Close()

// ... read every index in [100, 1000]; TruncateFront/TruncateBack are
// clamped so the whole leased range stays available. New writes continue.

// Lease ends early with Release, or automatically when its TTL elapses.
// Multiple leases are tracked independently: releasing one never affects
// another reader that is still within its validity period.
```

A lease can be renewed with `lease.Renew(time.Minute)` and queried with
`lease.Valid()`. While at least one valid lease covers a cut, truncation only
reclaims up to the tightest pinned boundary; once every lease covering the
range has ended (released or expired), the history becomes reclaimable again
and the lease registry is empty. `Log.LeaseCount()` reports the number of
active leases. Leases are in-memory and are not persisted across `Open`.



## Contact

Josh Baker [@tidwall](http://twitter.com/tidwall)

## License

`wal` source code is available under the MIT [License](/LICENSE).
