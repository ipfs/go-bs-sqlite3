package sqlite3bs

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	blocks "github.com/ipfs/go-block-format"
)

func TestAllKeysChanClosesRowsOnCancel(t *testing.T) {
	bs, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer bs.Close()

	for i := 0; i < 10; i++ {
		blk := blocks.NewBlock([]byte(fmt.Sprintf("block-%d", i)))
		if err := bs.Put(context.Background(), blk); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := bs.AllKeysChan(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Read one key then cancel early.
	<-ch
	cancel()
	// Wait for channel to close.
	for range ch {
	}

	// Poll briefly for connection release.
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if bs.db.Stats().InUse == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if inUse := bs.db.Stats().InUse; inUse != 0 {
		t.Fatalf("expected 0 in-use DB connections after canceled AllKeysChan, got %d (rows leaked)", inUse)
	}
}

func TestCanceledContextRespected(t *testing.T) {
	bs, err := Open(":memory:", Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer bs.Close()

	blk := blocks.NewBlock([]byte("hello"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := bs.Put(ctx, blk); !errors.Is(err, context.Canceled) {
		t.Fatalf("Put with canceled ctx: expected context.Canceled, got %v", err)
	}
	if _, err := bs.Has(ctx, blk.Cid()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Has with canceled ctx: expected context.Canceled, got %v", err)
	}
	if _, err := bs.Get(ctx, blk.Cid()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Get with canceled ctx: expected context.Canceled, got %v", err)
	}
}
