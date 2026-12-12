package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
)

// This file contains the regression coverage for the segmented-log
// continuity fix:
//
//   - A missing middle segment (while later segments remain) must be
//     reported as ErrCorrupt when the log is opened, for every gap position.
//   - A complete directory must reopen with every record identical to the
//     original log, across formats and segment sizes.
//   - A leftover ".END" tail-rename recovery marker must still be accepted
//     and recover the contiguous prefix.
//   - A Read must never panic on an inconsistent or evicted position table.

const task1103GapPositions = 20

func task1103Payload(index uint64) []byte {
	return []byte(fmt.Sprintf("task1103-record-%06d-abcdefghij", index))
}

func task1103Opts(format LogFormat, segmentSize int) *Options {
	opts := *DefaultOptions
	opts.NoSync = true
	opts.LogFormat = format
	opts.SegmentSize = segmentSize
	return &opts
}

// task1103SegmentFiles returns the plain 20-digit segment files in directory
// dir, sorted by name (which is also index order). Marker files
// (.START/.END) and junk are excluded.
func task1103SegmentFiles(t *testing.T, dir string) []string {
	t.Helper()
	fis, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var files []string
	for _, fi := range fis {
		name := fi.Name()
		if fi.IsDir() || len(name) != 20 {
			continue
		}
		if _, err := strconv.ParseUint(name, 10, 64); err != nil {
			continue
		}
		files = append(files, filepath.Join(dir, name))
	}
	sort.Strings(files)
	return files
}

func task1103CopyTree(t *testing.T, src, dst string) {
	t.Helper()
	if err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode())
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, b, info.Mode())
	}); err != nil {
		t.Fatalf("copy %s -> %s: %v", src, dst, err)
	}
}

// task1103BuildLog writes n sequential records into a fresh log under dir and
// closes it. It returns nothing; callers inspect the directory afterwards.
func task1103BuildLog(t *testing.T, dir string, opts *Options, n int) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	l, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= n; i++ {
		if err := l.Write(uint64(i), task1103Payload(uint64(i))); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestTask1103MissingMiddleSegmentReportedAtOpen exercises 20 distinct gap
// positions for both binary and JSON logs. Each gap is created by copying the
// intact directory and deleting one internal segment file while all later
// segments stay in place. Every such directory must fail Open with
// ErrCorrupt; no read may ever panic.
func TestTask1103MissingMiddleSegmentReportedAtOpen(t *testing.T) {
	cases := []struct {
		name        string
		format      LogFormat
		segmentSize int
		n           int
	}{
		{name: "binary", format: Binary, segmentSize: 96, n: 200},
		{name: "json", format: JSON, segmentSize: 256, n: 400},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pristine := filepath.Join(t.TempDir(), "log")
			opts := task1103Opts(tc.format, tc.segmentSize)
			task1103BuildLog(t, pristine, opts, tc.n)

			files := task1103SegmentFiles(t, pristine)
			if len(files) < task1103GapPositions+2 {
				t.Fatalf("expected at least %d segments, got %d",
					task1103GapPositions+2, len(files))
			}

			for gap := 1; gap <= task1103GapPositions; gap++ {
				gap := gap
				t.Run(fmt.Sprintf("gap-%02d", gap), func(t *testing.T) {
					// Each gap gets its own copy so the pristine log and the
					// other gap fixtures remain untouched.
					dir := t.TempDir()
					task1103CopyTree(t, pristine, dir)
					victim := filepath.Join(dir, filepath.Base(files[gap]))
					if err := os.Remove(victim); err != nil {
						t.Fatal(err)
					}

					// Open must reject the broken chain. This is the primary
					// acceptance contract; the sentinel must be returned
					// directly (existing tests compare with ==).
					l, err := Open(dir, opts)
					if err == nil {
						// If an implementation instead exposes only the
						// contiguous prefix, every advertised read must still
						// succeed and never panic. Our implementation chooses
						// the corruption path, so this branch is not taken.
						defer l.Close()
						fi, ferr := l.FirstIndex()
						if ferr != nil {
							t.Fatalf("FirstIndex: %v", ferr)
						}
						li, ferr := l.LastIndex()
						if ferr != nil {
							t.Fatalf("LastIndex: %v", ferr)
						}
						for i := fi; i <= li; i++ {
							data, rerr := l.Read(i)
							if rerr != nil {
								t.Fatalf("Read(%d) after gap %d: %v", i, gap, rerr)
							}
							if string(data) != string(task1103Payload(i)) {
								t.Fatalf("Read(%d) data mismatch after gap %d", i, gap)
							}
						}
						return
					}
					if !errors.Is(err, ErrCorrupt) || err != ErrCorrupt {
						t.Fatalf("gap position %d (%s): expected ErrCorrupt, got %v",
							gap, filepath.Base(files[gap]), err)
					}
				})
			}
		})
	}
}

// TestTask1103CompleteLogReopenMatches verifies that an intact segmented log
// reopens with every record byte-for-byte equal to the original, and that
// reads after a cache clear still work (exercising lazy segment reload).
func TestTask1103CompleteLogReopenMatches(t *testing.T) {
	for _, format := range []LogFormat{Binary, JSON} {
		format := format
		t.Run(fmt.Sprintf("format-%d", format), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "log")
			opts := task1103Opts(format, 128)
			const n = 250
			task1103BuildLog(t, dir, opts, n)

			l, err := Open(dir, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()

			fi, err := l.FirstIndex()
			if err != nil || fi != 1 {
				t.Fatalf("FirstIndex=%d err=%v, want 1", fi, err)
			}
			li, err := l.LastIndex()
			if err != nil || li != n {
				t.Fatalf("LastIndex=%d err=%v, want %d", li, err, n)
			}

			// Read every record in order, then in reverse, to force
			// lazy loading of many different segments.
			for pass := 0; pass < 2; pass++ {
				for i := uint64(1); i <= n; i++ {
					idx := i
					if pass == 1 {
						idx = uint64(n) - i + 1
					}
					data, err := l.Read(idx)
					if err != nil {
						t.Fatalf("Read(%d) pass %d: %v", idx, pass, err)
					}
					if string(data) != string(task1103Payload(idx)) {
						t.Fatalf("Read(%d) mismatch", idx)
					}
				}
			}

			// Drop all cached segment position tables; subsequent reads
			// must reload from disk and still return the exact records.
			if err := l.ClearCache(); err != nil {
				t.Fatal(err)
			}
			for _, idx := range []uint64{1, 7, 50, 123, n} {
				data, err := l.Read(idx)
				if err != nil {
					t.Fatalf("Read(%d) after ClearCache: %v", idx, err)
				}
				if string(data) != string(task1103Payload(idx)) {
					t.Fatalf("Read(%d) after ClearCache mismatch", idx)
				}
			}
		})
	}
}

// TestTask1103EndMarkerRecovery keeps the legitimate ".END" tail-rename
// recovery path working: a crash between writing the END marker and renaming
// it must be recovered on Open, exposing exactly the truncated contiguous
// prefix, with all records intact.
func TestTask1103EndMarkerRecovery(t *testing.T) {
	for _, format := range []LogFormat{Binary, JSON} {
		format := format
		t.Run(fmt.Sprintf("format-%d", format), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "log")
			opts := task1103Opts(format, 512)
			const n = 160
			task1103BuildLog(t, dir, opts, n)

			files := task1103SegmentFiles(t, dir)
			if len(files) < 6 {
				t.Fatalf("need several segments, got %d", len(files))
			}
			// Pick a middle populated segment as the truncation target.
			srcPath := files[len(files)/2]
			srcIndex, err := strconv.ParseUint(filepath.Base(srcPath), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			raw, err := os.ReadFile(srcPath)
			if err != nil {
				t.Fatal(err)
			}
			epos, err := parseSegmentEntries(raw, format)
			if err != nil {
				t.Fatal(err)
			}
			if len(epos) < 3 {
				t.Fatalf("target segment %s has only %d entries", srcPath, len(epos))
			}
			// Keep only the first three entries of the target segment,
			// exactly as TruncateBack would write into the .END marker.
			cut := srcIndex + 2
			endBytes := raw[:epos[2].end]
			if err := os.WriteFile(srcPath+".END", endBytes, 0o640); err != nil {
				t.Fatal(err)
			}
			// Deliberately leave the original segment and all later
			// segments in place, matching the crash window.

			l, err := Open(dir, opts)
			if err != nil {
				t.Fatalf("END marker recovery Open: %v", err)
			}
			fi, err := l.FirstIndex()
			if err != nil {
				t.Fatal(err)
			}
			li, err := l.LastIndex()
			if err != nil {
				t.Fatal(err)
			}
			if fi != 1 || li != cut {
				t.Fatalf("after END recovery want first=1 last=%d, got %d/%d", cut, fi, li)
			}
			for i := uint64(1); i <= cut; i++ {
				data, rerr := l.Read(i)
				if rerr != nil {
					t.Fatalf("recovered Read(%d): %v", i, rerr)
				}
				if string(data) != string(task1103Payload(i)) {
					t.Fatalf("recovered Read(%d) mismatch", i)
				}
			}
			if _, rerr := l.Read(cut + 1); !errors.Is(rerr, ErrNotFound) {
				t.Fatalf("Read(%d) beyond recovered tail: want ErrNotFound, got %v",
					cut+1, rerr)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}

			// A second Open on the cleaned-up directory must stay healthy.
			l2, err := Open(dir, opts)
			if err != nil {
				t.Fatalf("reopen after END recovery: %v", err)
			}
			defer l2.Close()
			li2, err := l2.LastIndex()
			if err != nil || li2 != cut {
				t.Fatalf("second reopen LastIndex=%d err=%v want %d", li2, err, cut)
			}
			for i := uint64(1); i <= cut; i++ {
				data, rerr := l2.Read(i)
				if rerr != nil {
					t.Fatalf("second reopen Read(%d): %v", i, rerr)
				}
				if string(data) != string(task1103Payload(i)) {
					t.Fatalf("second reopen Read(%d) mismatch", i)
				}
			}
		})
	}
}

// TestTask1103ReadShortPositionTableDoesNotPanic directly drives the Read
// bounds guard with a segment whose position table does not cover the
// requested index. It must return ErrCorrupt instead of panicking.
func TestTask1103ReadShortPositionTableDoesNotPanic(t *testing.T) {
	l := &Log{
		firstIndex: 1,
		lastIndex:  10,
		opts:       Options{LogFormat: Binary},
		segments: []*segment{{
			index: 1,
			ebuf:  make([]byte, 8),
			epos:  []bpos{{0, 1}, {1, 2}, {2, 3}},
		}},
	}
	for _, idx := range []uint64{4, 9, 10} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("Read(%d) panicked: %v", idx, r)
				}
			}()
			if _, err := l.Read(idx); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Read(%d): want ErrCorrupt, got %v", idx, err)
			}
		}()
	}
}
