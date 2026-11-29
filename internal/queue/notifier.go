package queue

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Notifier struct {
	pool    *pgxpool.Pool
	waker   *Waker
	logger  *slog.Logger
	retry   time.Duration
	channel string
}

func NewNotifier(pool *pgxpool.Pool, waker *Waker, logger *slog.Logger) *Notifier {
	return &Notifier{
		pool:    pool,
		waker:   waker,
		logger:  logger,
		retry:   time.Second,
		channel: "hookrelay_deliveries",
	}
}

func (n *Notifier) Run(ctx context.Context) {
	for ctx.Err() == nil {
		conn, err := n.pool.Acquire(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			n.logger.Warn("acquire notification connection", "error", err)
			if !sleep(ctx, n.retry) {
				return
			}
			continue
		}
		_, err = conn.Exec(ctx, "LISTEN "+n.channel)
		if err != nil {
			detachListener(conn)
			if ctx.Err() != nil {
				return
			}
			n.logger.Warn("listen for delivery notifications", "error", err)
			if !sleep(ctx, n.retry) {
				return
			}
			continue
		}
		n.logger.Info("listening for delivery notifications", "channel", n.channel)
		for ctx.Err() == nil {
			if _, err := conn.Conn().WaitForNotification(ctx); err != nil {
				if ctx.Err() == nil {
					n.logger.Warn("wait for delivery notification", "error", err)
				}
				break
			}
			n.waker.Wake()
		}
		detachListener(conn)
		if ctx.Err() == nil && !sleep(ctx, n.retry) {
			return
		}
	}
}

func detachListener(conn *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := conn.Exec(ctx, "UNLISTEN *"); err == nil {
		conn.Release()
		return
	}
	hijacked := conn.Hijack()
	_ = hijacked.Close(context.Background())
}

func sleep(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
