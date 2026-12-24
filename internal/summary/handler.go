package summary

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"
)

// ObjectStore is the subset of S3 used by the summary handler.
type ObjectStore interface {
	Get(ctx context.Context, bucket, key string) ([]byte, error)
	Put(ctx context.Context, bucket, key, contentType string, body []byte) error
	List(ctx context.Context, bucket, prefix string) ([]string, error)
}

// Handler turns archive objects into per-object parts and a combined daily file.
type Handler struct {
	Store ObjectStore
	Now   func() time.Time
}

// Handle processes one S3 notification.
func (h *Handler) Handle(ctx context.Context, evt events.S3Event) error {
	now := h.Now
	if now == nil {
		now = time.Now
	}
	seen := map[string]map[string]struct{}{}
	for _, record := range evt.Records {
		bucket := record.S3.Bucket.Name
		key, err := url.QueryUnescape(record.S3.Object.Key)
		if err != nil {
			return fmt.Errorf("decode object key: %w", err)
		}
		if !isArchiveObject(key) {
			continue
		}
		parts, err := h.writeParts(ctx, bucket, key)
		if err != nil {
			return err
		}
		if seen[bucket] == nil {
			seen[bucket] = map[string]struct{}{}
		}
		for _, part := range parts {
			seen[bucket][part.Date] = struct{}{}
		}
	}
	for bucket, dates := range seen {
		for date := range dates {
			if err := h.rebuild(ctx, bucket, date, now()); err != nil {
				return err
			}
		}
	}
	return nil
}

func (h *Handler) writeParts(ctx context.Context, bucket, key string) ([]Part, error) {
	body, err := h.Store.Get(ctx, bucket, key)
	if err != nil {
		return nil, err
	}
	lines, err := ParseLines(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	if len(lines) == 0 {
		return nil, nil
	}
	parts, err := PartsByDate(key, lines)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	for _, part := range parts {
		encoded, err := json.MarshalIndent(part, "", "  ")
		if err != nil {
			return nil, err
		}
		encoded = append(encoded, '\n')
		if err := h.Store.Put(ctx, bucket, PartKey(part.Date, key), "application/json", encoded); err != nil {
			return nil, err
		}
	}
	return parts, nil
}

// refreshPart rewrites a part stored before parts listed their events. Without
// the event ids the daily file cannot be deduplicated, so the part is built
// again from its archive object.
func (h *Handler) refreshPart(ctx context.Context, bucket string, old Part) (Part, error) {
	parts, err := h.writeParts(ctx, bucket, old.SourceKey)
	if err != nil {
		return Part{}, fmt.Errorf("refresh part: %w", err)
	}
	for _, part := range parts {
		if part.Date == old.Date {
			return part, nil
		}
	}
	return Part{}, fmt.Errorf("refresh part: %s has no lines for %s", old.SourceKey, old.Date)
}

func (h *Handler) rebuild(ctx context.Context, bucket, date string, generatedAt time.Time) error {
	keys, err := h.Store.List(ctx, bucket, "summaries/parts/"+date+"/")
	if err != nil {
		return err
	}
	var parts []Part
	for _, key := range keys {
		if !strings.HasSuffix(key, ".json") {
			continue
		}
		body, err := h.Store.Get(ctx, bucket, key)
		if err != nil {
			return err
		}
		var part Part
		if err := json.Unmarshal(body, &part); err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		if part.missingEvents() {
			if part, err = h.refreshPart(ctx, bucket, part); err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
		}
		parts = append(parts, part)
	}
	daily, err := Merge(date, parts, generatedAt)
	if err != nil {
		return err
	}
	encoded, err := json.MarshalIndent(daily, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return h.Store.Put(ctx, bucket, DailyKey(date), "application/json", encoded)
}

func isArchiveObject(key string) bool {
	return strings.HasPrefix(key, "archives/") && strings.HasSuffix(key, ".jsonl")
}
