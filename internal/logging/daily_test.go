package logging

import (
	"os"
	"path/filepath"
	"testing"
)

// TestWriteAfterCloseReopens guards the shutdown-path panic: Close() nils
// r.current, and a same-day Write used to skip rotation (r.day still set) and
// hit a nil file. The documented contract is that Writes after Close reopen
// today's file.
func TestWriteAfterCloseReopens(t *testing.T) {
	dir := t.TempDir()
	r, err := NewDailyRotator(dir, "test", 0)
	if err != nil {
		t.Fatalf("NewDailyRotator: %v", err)
	}
	if _, err := r.Write([]byte("before close\n")); err != nil {
		t.Fatalf("Write before Close: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := r.Write([]byte("after close\n")); err != nil {
		t.Fatalf("Write after Close: %v", err)
	}
	_ = r.Close()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("expected exactly one log file, got %d", len(entries))
	}
	data, err := os.ReadFile(filepath.Join(dir, entries[0].Name()))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	want := "before close\nafter close\n"
	if string(data) != want {
		t.Fatalf("log content = %q, want %q", string(data), want)
	}
}
