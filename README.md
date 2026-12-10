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

### Branch isolation for delayed writes

A truncation rolls the log back, so a write request that was prepared from
the pre-truncation state may target indexes that have been rewritten on the
new branch. To keep such stale requests from being committed onto the new
log, obtain a branch token with `Branch()` and submit writes through
`Append` / `AppendBatch`:

```go
token, err := log.Branch()

// Commit while the token is still current.
req, err := log.Append(token, index, data)
if errors.Is(err, wal.ErrBranchExpired) {
    // The branch was truncated before this request could commit. Nothing was
    // written; obtain a new token and retry against the current log state.
    token, err = log.Branch()
}
```

Any `TruncateFront` or `TruncateBack` starts a new branch and expires every
previously issued token; requests still waiting to commit are woken and
failed with `ErrBranchExpired` without changing the log. The current branch
keeps accepting commits, and rejected requests never block later writes. The
branch generation is persisted, so the isolation also holds after the log is
closed and reopened. `Write` and `WriteBatch` keep their original behavior
and remain the simpler choice when fencing is not needed.



## Contact

Josh Baker [@tidwall](http://twitter.com/tidwall)

## License

`wal` source code is available under the MIT [License](/LICENSE).
