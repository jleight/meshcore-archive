package record

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/klauspost/compress/zstd"
)

// PartialSuffix marks a segment that is still being written. The compactor
// ignores these, so a recorder that dies mid-segment leaves a file nothing
// reads, and the other replica's copy covers the gap.
const PartialSuffix = ".partial"

// SegmentExt is the extension of a finished segment.
const SegmentExt = ".ndjson.zst"

// Message is one line of a raw segment.
type Message struct {
	ReceivedAt string `json:"received_at"`
	Broker     string `json:"broker"`
	Topic      string `json:"topic"`
	Retained   bool   `json:"retained"`
	QoS        byte   `json:"qos"`
	// Payload holds the payload verbatim when it is valid UTF-8, which every
	// MeshCore observer payload is. Anything else goes in PayloadB64.
	Payload    *string `json:"payload,omitempty"`
	PayloadB64 []byte  `json:"payload_b64,omitempty"`
}

// SegmentPath is where the segment starting at start is written. Segments are
// grouped by the UTC hour they start in, and never cross into the next one.
func SegmentPath(root string, start time.Time, instance string) string {
	start = start.UTC()
	return filepath.Join(
		root,
		"date="+start.Format("2006-01-02"),
		"hour="+start.Format("15"),
		fmt.Sprintf("%s-%s%s", start.Format("150405"), instance, SegmentExt),
	)
}

// segmentWriter writes Messages to time-bounded zstd NDJSON segments. It opens
// a segment lazily on the first message, so quiet periods leave no files.
type segmentWriter struct {
	root     string
	instance string
	interval time.Duration

	start time.Time
	path  string
	file  *os.File
	zw    *zstd.Encoder
	enc   *json.Encoder
	count int
}

func (w *segmentWriter) write(m *Message, now time.Time) error {
	if w.file != nil && !now.Before(w.start.Add(w.interval)) {
		if err := w.close(); err != nil {
			return err
		}
	}
	if w.file == nil {
		if err := w.open(now); err != nil {
			return err
		}
	}
	w.count++
	return w.enc.Encode(m)
}

// rotateIfDue closes the current segment once its window has passed, so a
// quiet broker doesn't hold a segment open into the next window.
func (w *segmentWriter) rotateIfDue(now time.Time) error {
	if w.file != nil && !now.Before(w.start.Add(w.interval)) {
		return w.close()
	}
	return nil
}

func (w *segmentWriter) open(now time.Time) error {
	w.start = now.UTC().Truncate(w.interval)
	w.path = SegmentPath(w.root, w.start, w.instance)

	if err := os.MkdirAll(filepath.Dir(w.path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(w.path+PartialSuffix, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	zw, err := zstd.NewWriter(f, zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	if err != nil {
		f.Close()
		return err
	}

	w.file, w.zw, w.enc, w.count = f, zw, json.NewEncoder(zw), 0
	w.enc.SetEscapeHTML(false)
	return nil
}

// close finishes the current segment and renames it into place.
func (w *segmentWriter) close() error {
	if w.file == nil {
		return nil
	}
	f, zw, path, count := w.file, w.zw, w.path, w.count
	w.file, w.zw, w.enc = nil, nil, nil

	err := zw.Close()
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("close segment %s: %w", path, err)
	}
	if err := os.Rename(path+PartialSuffix, path); err != nil {
		return err
	}
	logger.Info("segment closed", "path", path, "messages", count)
	return nil
}
