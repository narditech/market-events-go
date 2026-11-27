package consume

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/segmentio/kafka-go"
)

// Reader is the subset of kafka.Reader used by the loop.
type Reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
}

// Loop fetches, handles, and commits one message at a time.
type Loop struct {
	Reader Reader
	Handle func(context.Context, kafka.Message) error
	Log    *slog.Logger
}

// Run processes messages until ctx is cancelled or a handler/commit error occurs.
// Cancellation is a clean shutdown. A handler error leaves the offset uncommitted
// so a later process start can read the message again.
func (l *Loop) Run(ctx context.Context) error {
	for {
		msg, err := l.Reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("fetch message: %w", err)
		}
		if err := l.Handle(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			l.Log.Error("handle message", "err", err, "topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset)
			return err
		}
		if err := l.Reader.CommitMessages(ctx, msg); err != nil {
			if ctx.Err() != nil {
				l.Log.Info("shutdown before offset commit", "offset", msg.Offset, "err", err)
				return nil
			}
			return fmt.Errorf("commit offset: %w", err)
		}
	}
}
