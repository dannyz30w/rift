package history

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// MonotonicClock produces strictly non-decreasing monotonic nanosecond timestamps
// using atomic operations (safe on weakly ordered CPUs such as Apple Silicon).
type MonotonicClock struct {
	start time.Time
	last  atomic.Int64
}

// NewMonotonicClock initializes a clock anchored at the current monotonic instant.
func NewMonotonicClock() *MonotonicClock {
	return &MonotonicClock{start: time.Now()}
}

// Now returns monotonic nanoseconds since clock creation, strictly atomic and non-decreasing.
func (c *MonotonicClock) Now() int64 {
	elapsed := time.Since(c.start).Nanoseconds()
	if elapsed < 1 {
		elapsed = 1
	}
	for {
		prev := c.last.Load()
		next := elapsed
		if next <= prev {
			next = prev + 1
		}
		if c.last.CompareAndSwap(prev, next) {
			return next
		}
	}
}

// Recorder streams Op records to history.jsonl and retains an in-memory copy for analysis.
type Recorder struct {
	mu     sync.Mutex
	file   *os.File
	writer *bufio.Writer
	ops    []Op
	nextID atomic.Uint64
	clock  *MonotonicClock
}

// NewRecorder creates a Recorder writing to <runDir>/history.jsonl.
func NewRecorder(runDir string) (*Recorder, error) {
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return nil, fmt.Errorf("create run dir: %w", err)
	}
	path := filepath.Join(runDir, "history.jsonl")
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("create history.jsonl: %w", err)
	}
	return &Recorder{
		file:   f,
		writer: bufio.NewWriterSize(f, 64*1024),
		clock:  NewMonotonicClock(),
	}, nil
}

// Clock returns the shared atomic monotonic clock.
func (r *Recorder) Clock() *MonotonicClock {
	return r.clock
}

// NextOpID allocates a unique monotonic operation ID.
func (r *Recorder) NextOpID() uint64 {
	return r.nextID.Add(1)
}

// Record appends an operation to history.jsonl and memory atomically under mutex.
func (r *Recorder) Record(op Op) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, err := json.Marshal(op)
	if err != nil {
		return fmt.Errorf("marshal op: %w", err)
	}
	if _, err := r.writer.Write(b); err != nil {
		return fmt.Errorf("write op: %w", err)
	}
	if err := r.writer.WriteByte('\n'); err != nil {
		return fmt.Errorf("write newline: %w", err)
	}
	r.ops = append(r.ops, op)
	return nil
}

// Ops returns a snapshot copy of all recorded operations.
func (r *Recorder) Ops() []Op {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Op, len(r.ops))
	copy(out, r.ops)
	return out
}

// Flush flushes buffered JSONL writes to disk.
func (r *Recorder) Flush() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.writer == nil {
		return nil
	}
	return r.writer.Flush()
}

// Close flushes and closes history.jsonl.
func (r *Recorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.file == nil {
		return nil
	}
	if err := r.writer.Flush(); err != nil {
		_ = r.file.Close()
		r.file = nil
		return err
	}
	err := r.file.Close()
	r.file = nil
	return err
}

// LoadHistory reads history.jsonl from disk.
func LoadHistory(path string) ([]Op, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var ops []Op
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1024*1024), 16*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var op Op
		if err := json.Unmarshal(line, &op); err != nil {
			return nil, fmt.Errorf("decode history line: %w", err)
		}
		ops = append(ops, op)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return ops, nil
}

// WriteJSON writes any artifact struct prettily to a JSON file.
func WriteJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

// WriteCompactJSON writes large state artifacts without indentation to avoid
// multi-hundred-megabyte JSON files at 100k+ vector scale.
func WriteCompactJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

// ReadJSON reads a JSON artifact file into dst.
func ReadJSON(path string, dst any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}
