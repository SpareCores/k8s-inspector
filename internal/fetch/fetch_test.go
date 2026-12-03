package fetch

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRegisterWritesLateEntriesOnce(t *testing.T) {
	dir := t.TempDir()
	specs := []Spec{{ID: "a", URL: "https://x/a.gguf"}, {ID: "b", HF: "o/r"}}
	for range 2 {
		if err := Register(dir, "llm__x", specs); err != nil {
			t.Fatal(err)
		}
	}
	// an entry the controller seeded is not duplicated
	os.WriteFile(filepath.Join(dir, "queue", "000001-c--llm__x.json"), []byte("{}"), 0o644)
	Register(dir, "llm__x", []Spec{{ID: "c", URL: "u"}})
	files, _ := filepath.Glob(filepath.Join(dir, "queue", "*.json"))
	if len(files) != 3 {
		t.Fatalf("queue = %v", files)
	}
	if _, err := os.Stat(filepath.Join(dir, "queue", "999999-a--llm__x.json")); err != nil {
		t.Fatal(err)
	}
}

func TestAwaitReadyFailedTimeout(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "a.ready"), []byte(`{"id":"a","bytes":2097152,"seconds":1,"mb_s":2}`), 0o644)
	os.WriteFile(filepath.Join(dir, "b.ready"), []byte(`{"id":"b","bytes":2097152,"seconds":3,"mb_s":1}`), 0o644)
	stats, err := Await(context.Background(), dir, "h", []Spec{{ID: "a"}, {ID: "b"}}, time.Second, 5*time.Millisecond)
	if err != nil || stats.MBPerSec != 1 {
		t.Fatalf("stats %+v err %v", stats, err)
	}

	os.WriteFile(filepath.Join(dir, "c.failed"), []byte(`{"id":"c","error":"boom"}`), 0o644)
	var failed *FailedError
	if _, err := Await(context.Background(), dir, "h", []Spec{{ID: "c"}}, time.Second, 5*time.Millisecond); !errors.As(err, &failed) || failed.Message != "boom" {
		t.Fatalf("err %v", err)
	}
	var timeout *TimeoutError
	if _, err := Await(context.Background(), dir, "h", []Spec{{ID: "d"}}, 50*time.Millisecond, 5*time.Millisecond); !errors.As(err, &timeout) {
		t.Fatalf("err %v", err)
	}
}

func TestRelease(t *testing.T) {
	dir := t.TempDir()
	if err := Release(dir, "h", []Spec{{ID: "a"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "a--h.release")); err != nil {
		t.Fatal(err)
	}
}

func TestRegisterTakesBackTheHoldersRelease(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "a--h.release"), nil, 0o644)
	os.WriteFile(filepath.Join(dir, "a--other.release"), nil, 0o644)
	if err := Register(dir, "h", []Spec{{ID: "a"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "a--h.release")); !os.IsNotExist(err) {
		t.Fatalf("own release stays: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "a--other.release")); err != nil {
		t.Fatalf("another holder's release must stay: %v", err)
	}
}
