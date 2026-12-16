package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestCombinedWrites(t *testing.T) {
	t.Setenv("KUASAR_GROUP_WRITE", "1")
	st := testStore(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	q := "INSERT INTO short_writes(id) VALUES(?)"
	_, err := st.db.ExecContext(ctx, "CREATE TABLE short_writes(id INTEGER PRIMARY KEY)")
	if err != nil {
		t.Fatal(err)
	}
	hold, e := st.db.Conn(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer hold.Close()
	out := make(chan error, 4)
	submit := func(c context.Context, id int) { _, e := st.shortExec(c, q, id); out <- e }
	waitQueue := func(n int) {
		t.Helper()
		for {
			st.short.mu.Lock()
			count := len(st.short.items)
			st.short.mu.Unlock()
			if count == n {
				return
			}
			if ctx.Err() != nil {
				t.Fatal("queue timeout")
			}
			time.Sleep(time.Millisecond)
		}
	}
	go submit(ctx, 1)
	waitQueue(1)
	go submit(ctx, 1)
	waitQueue(2)
	go submit(ctx, 2)
	waitQueue(3)
	stopped, c := context.WithCancel(ctx)
	go submit(stopped, 3)
	waitQueue(4)
	c()
	if e := <-out; !errors.Is(e, context.Canceled) {
		t.Fatal("premature success", e)
	}
	var n int
	if e = hold.QueryRowContext(ctx, "SELECT count(*) FROM short_writes").Scan(&n); e != nil || n != 0 {
		t.Fatal(e, n)
	}
	hold.Close()
	failed := 0
	for range 3 {
		if e := <-out; e != nil {
			failed++
		}
	}
	if failed != 1 {
		t.Fatal(failed)
	}
	if e = st.db.QueryRowContext(ctx, "SELECT count(*) FROM short_writes WHERE id IN (1,2)").Scan(&n); e != nil || n != 2 {
		t.Fatal(n, e)
	}
	if e = st.db.QueryRowContext(ctx, "SELECT count(*) FROM short_writes WHERE id=3").Scan(&n); e != nil || n != 0 {
		t.Fatal(n, e)
	}
}

// A failed commit must leave no visible prefix, including statements
// that succeeded before a deferred constraint was checked.
func TestShortWriteDeferredFailure(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	c, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, stmt := range []string{"PRAGMA foreign_keys=ON", "CREATE TABLE batch_parent(id INTEGER PRIMARY KEY)", "CREATE TABLE batch_child(id INTEGER REFERENCES batch_parent(id) DEFERRABLE INITIALLY DEFERRED)"} {
		if _, err := c.ExecContext(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	batch := []*shortWrite{{ctx: ctx, query: "INSERT INTO batch_parent VALUES(1)"}, {ctx: ctx, query: "INSERT INTO batch_child VALUES(2)"}}
	if err := applyShort(ctx, c, batch); err == nil {
		t.Fatal("expected deferred constraint failure")
	}
	var n int
	if err := c.QueryRowContext(ctx, "SELECT count(*) FROM batch_parent").Scan(&n); err != nil || n != 0 {
		t.Fatalf("partial write: %d, %v", n, err)
	}
}
