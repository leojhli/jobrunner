package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"jobrunner/internal/store"
)

const (
	logChunk    = 64 << 10 // largest single row
	logBuffer   = 1 << 20  // most output held in memory while the database is slow
	logLimit    = 10 << 20 // most output kept per attempt
	logInterval = 300 * time.Millisecond
)

// logSink batches a job's output into rows. Write never blocks, so a slow
// database cannot stall the job; if the buffer fills up, output is dropped and
// a note in the log says how much.
type logSink struct {
	append func(ctx context.Context, seq int, data []byte) error

	mu      sync.Mutex
	buf     []byte
	kept    int
	dropped int

	// Used only by the flushing goroutine.
	seq     int
	pending []byte // chunk being written; kept until the database confirms it
	dead    bool   // the attempt is stale, so nothing more will be accepted

	stop, stopped chan struct{}
}

func newLogSink(append func(context.Context, int, []byte) error) *logSink {
	s := &logSink{append: append, stop: make(chan struct{}), stopped: make(chan struct{})}
	go s.loop()
	return s
}

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	room := max(0, min(len(p), logBuffer-len(s.buf), logLimit-s.kept))
	s.buf = append(s.buf, p[:room]...)
	s.kept += room
	s.dropped += len(p) - room
	return len(p), nil
}

func (s *logSink) loop() {
	defer close(s.stopped)
	tick := time.NewTicker(logInterval)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			s.flush(ctx)
			cancel()
		case <-s.stop:
			return
		}
	}
}

// flush writes everything buffered so far. After an error it resends the same
// chunk under the same number next time, so output is neither lost nor doubled.
func (s *logSink) flush(ctx context.Context) error {
	for !s.dead {
		if s.pending == nil {
			s.mu.Lock()
			n := min(len(s.buf), logChunk)
			s.pending = append([]byte(nil), s.buf[:n]...)
			s.buf = s.buf[n:]
			s.mu.Unlock()
			if n == 0 {
				s.pending = nil
				return nil
			}
		}
		err := s.append(ctx, s.seq, s.pending)
		if errors.Is(err, store.ErrStale) {
			s.dead = true
			return nil
		}
		if err != nil {
			return err
		}
		s.seq++
		s.pending = nil
	}
	return nil
}

// Close writes what is left. It gives up when ctx ends.
func (s *logSink) Close(ctx context.Context) error {
	close(s.stop)
	<-s.stopped
	s.mu.Lock()
	if s.dropped > 0 {
		s.buf = append(s.buf, fmt.Sprintf("\n[jobrunner: %d bytes of output were dropped]\n", s.dropped)...)
	}
	s.mu.Unlock()
	for {
		err := s.flush(ctx)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(200 * time.Millisecond):
		}
	}
}
