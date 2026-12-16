package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"sync"
	"time"
)

type shortWrite struct {
	ctx   context.Context
	query string
	args  []any
	res   sql.Result
	err   error
	taken bool
	done  chan struct{}
}
type shortQueue struct {
	mu     sync.Mutex
	active bool
	items  []*shortWrite
}

// A caller keeps its lifecycle fence until its own write commits or fails.
// No timer to build up a batch. Only independent single-statement mutations
// can opt in; multi-statement admission and snapshot transactions stay intact.
func (s *Store) shortExec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if os.Getenv("KUASAR_GROUP_WRITE") != "1" {
		return s.db.ExecContext(ctx, query, args...)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w := &shortWrite{ctx: ctx, query: query, args: args, done: make(chan struct{})}
	q := &s.short
	q.mu.Lock()
	if len(q.items) >= 128 {
		q.mu.Unlock()
		return s.db.ExecContext(ctx, query, args...)
	}
	q.items = append(q.items, w)
	if !q.active {
		q.active = true
		go s.drainWrites()
	}
	q.mu.Unlock()
	select {
	case <-w.done:
	case <-ctx.Done():
		q.mu.Lock()
		if !w.taken {
			for i, item := range q.items {
				if item == w {
					q.items[i] = nil
					break
				}
			}
			q.mu.Unlock()
			return nil, ctx.Err()
		}
		q.mu.Unlock()
		<-w.done
	}
	return w.res, w.err
}
func (s *Store) drainWrites() {
	q := &s.short
	for {
		q.mu.Lock()
		if len(q.items) == 0 {
			q.active = false
			q.items = nil
			q.mu.Unlock()
			return
		}
		q.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		conn, err := s.db.Conn(ctx)
		q.mu.Lock()
		var batch []*shortWrite
		for len(q.items) > 0 && len(batch) < 16 {
			w := q.items[0]
			q.items[0] = nil
			q.items = q.items[1:]
			if w != nil {
				w.taken = true
				batch = append(batch, w)
			}
		}
		q.mu.Unlock()
		if err == nil {
			if len(batch) > 0 {
				err = applyShort(ctx, conn, batch)
			}
			conn.Close()
		}
		cancel()
		if os.Getenv("KUASAR_POOL_TRACE") == "1" {
			fmt.Fprintf(os.Stderr, "SHORT_TX n=%d success=%t\n", len(batch), err == nil)
		}
		for _, w := range batch {
			if err != nil {
				w.res = nil
				w.err = err
			}
			close(w.done)
		}
	}
}
func applyShort(ctx context.Context, conn *sql.Conn, batch []*shortWrite) error {
	if len(batch) == 1 {
		w := batch[0]
		w.res, w.err = conn.ExecContext(w.ctx, w.query, w.args...)
		return nil
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err := tx.Rollback(); err != nil && err != sql.ErrTxDone {
			discardShortConn(conn)
		}
	}()
	for _, w := range batch {
		if w.err = w.ctx.Err(); w.err != nil {
			continue
		}
		if _, err = tx.ExecContext(ctx, "SAVEPOINT single_write"); err != nil {
			return err
		}
		w.res, w.err = tx.ExecContext(w.ctx, w.query, w.args...)
		if w.err != nil {
			if _, err = tx.ExecContext(ctx, "ROLLBACK TO single_write"); err != nil {
				return err
			}
		}
		if _, err = tx.ExecContext(ctx, "RELEASE single_write"); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		// database/sql consumes the Tx even when SQLite leaves the
		// transaction open after a failed COMMIT. Roll back on the pinned
		// connection before any queued request can borrow it again.
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, e := conn.ExecContext(cleanup, "ROLLBACK"); e != nil {
			discardShortConn(conn)
		}
		return err
	}
	return nil
}

func discardShortConn(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}
