package wal

import (
	"fmt"
	"math/rand"
	"os"
	"sync"
	"testing"
)

func TestZZStressReadEvict(t *testing.T) {
	dir := "testlog/zz-stress-evict"
	_ = os.RemoveAll(dir)
	l, err := Open(dir, &Options{NoSync: true, SegmentSize: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for i := uint64(1); i <= 500; i++ {
		if err := l.Write(i, []byte(fmt.Sprintf("stress-data-%06d", i))); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(seed)))
			for i := 0; i < 500; i++ {
				idx := uint64(r.Intn(500) + 1)
				if _, err := l.Read(idx); err != nil {
					panic(err)
				}
			}
		}(w)
	}
	wg.Wait()
}
