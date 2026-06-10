// Package logging provides a daily-rotating io.Writer used to back the
// server's standard logger. One file per day, files older than retentionDays
// are deleted on each rotation.
package logging

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const dayLayout = "2006-01-02"

// DailyRotator writes log lines to <dir>/<prefix>-YYYY-MM-DD.log, rolling
// over the first time it sees a Write after midnight local time.
//
// It is safe for concurrent use.
type DailyRotator struct {
	mu        sync.Mutex
	dir       string
	prefix    string
	retention time.Duration
	current   *os.File
	day       string
}

// NewDailyRotator opens (or creates) today's file under dir. retentionDays
// controls how many days of files to keep; zero or negative disables pruning.
func NewDailyRotator(dir, prefix string, retentionDays int) (*DailyRotator, error) {
	if dir == "" {
		return nil, fmt.Errorf("logging: dir must not be empty")
	}
	if prefix == "" {
		prefix = "trancode"
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("logging: mkdir %s: %w", dir, err)
	}
	r := &DailyRotator{
		dir:       dir,
		prefix:    prefix,
		retention: time.Duration(retentionDays) * 24 * time.Hour,
	}
	if err := r.rotateLocked(time.Now()); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *DailyRotator) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	if today := now.Format(dayLayout); today != r.day {
		if err := r.rotateLocked(now); err != nil {
			return 0, err
		}
	}
	return r.current.Write(p)
}

func (r *DailyRotator) rotateLocked(now time.Time) error {
	day := now.Format(dayLayout)
	path := filepath.Join(r.dir, r.prefix+"-"+day+".log")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0644)
	if err != nil {
		return fmt.Errorf("logging: open %s: %w", path, err)
	}
	if r.current != nil {
		_ = r.current.Close()
	}
	r.current = f
	r.day = day
	r.prune(now)
	return nil
}

// prune deletes files matching <prefix>-*.log whose date stamp is older than
// retention. We parse the date from the filename rather than mtime so a
// `touch` doesn't accidentally extend a file's life.
func (r *DailyRotator) prune(now time.Time) {
	if r.retention <= 0 {
		return
	}
	entries, err := os.ReadDir(r.dir)
	if err != nil {
		return
	}
	cutoff := now.Add(-r.retention)
	prefix := r.prefix + "-"
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, ".log") {
			continue
		}
		stamp := strings.TrimSuffix(strings.TrimPrefix(name, prefix), ".log")
		t, err := time.ParseInLocation(dayLayout, stamp, time.Local)
		if err != nil {
			continue
		}
		if t.Before(cutoff) {
			_ = os.Remove(filepath.Join(r.dir, name))
		}
	}
}

// Close flushes and closes the current file. Subsequent Writes will reopen
// today's file.
func (r *DailyRotator) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.current == nil {
		return nil
	}
	err := r.current.Close()
	r.current = nil
	// Force the day-change check on the next Write: without this, a Write
	// arriving the same day would skip rotateLocked and hit a nil r.current.
	r.day = ""
	return err
}
