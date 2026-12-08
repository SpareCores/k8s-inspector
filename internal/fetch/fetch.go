// Package fetch is sc-run's side of the artifact fetcher protocol: the fetcher service Pod of the node
// downloads the model files a task needs into the shared models directory, `sc-run exec` waits for them
// (`Await`) and says it is done with them (`Release`). All state is files under one directory (/models/.fetch):
//
//	queue/<seq:06d>-<id>--<holder>.json   one entry per (artifact, holder), processed by the fetcher in name order
//	<id>.ready                            JSON {"id","path","bytes","seconds","mb_s"}, written by the fetcher
//	<id>.failed                           JSON {"id","error"}, written by the fetcher
//	<id>--<holder>.release                written by the holder when it no longer needs the artifact
//
// The controller seeds the queue through the fetcher's environment; Register adds an entry for a holder whose
// entry is missing (late registration, seq lateSeq), so a task never waits for something nobody downloads.
package fetch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// lateSeq is the sequence number of an entry that sc-run registers itself: after everything the controller queued.
const lateSeq = 999999

// Spec is one artifact: a file to download from a URL, or a Hugging Face repository.
type Spec struct {
	ID       string `json:"id"`
	URL      string `json:"url,omitempty"`
	HF       string `json:"hf,omitempty"`
	Revision string `json:"revision,omitempty"`
}

type queueEntry struct {
	Seq      int    `json:"seq"`
	Holder   string `json:"holder"`
	Artifact Spec   `json:"artifact"`
}

type ready struct {
	Bytes   int64   `json:"bytes"`
	Seconds float64 `json:"seconds"`
}

type failed struct {
	Error string `json:"error"`
}

// Stats is what a wait cost: the seconds spent waiting and the download speed of the artifacts in MB/s of
// 10^6 bytes, like the fetcher's mb_s (0 when unknown).
type Stats struct {
	WaitSeconds float64
	MBPerSec    float64
}

// FailedError means the fetcher gave up on an artifact.
type FailedError struct{ ID, Message string }

func (e *FailedError) Error() string {
	return fmt.Sprintf("artifact %s: download failed: %s", e.ID, e.Message)
}

// TimeoutError means the artifact was not ready in time.
type TimeoutError struct {
	ID      string
	Seconds int
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("artifact %s: not ready after %ds", e.ID, e.Seconds)
}

// Register queues the artifacts of holder that have no queue entry yet and takes back the holder's releases: a step
// that runs again in the same attempt needs its artifacts again, and the fetcher counts a queued holder that has not
// released as holding the artifact (it downloads an artifact that was deleted after the release).
func Register(dir, holder string, specs []Spec) error {
	queue := filepath.Join(dir, "queue")
	if err := os.MkdirAll(queue, 0o755); err != nil {
		return err
	}
	for _, spec := range specs {
		release := filepath.Join(dir, fmt.Sprintf("%s--%s.release", spec.ID, holder))
		if err := os.Remove(release); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		found, err := filepath.Glob(filepath.Join(queue, fmt.Sprintf("*-%s--%s.json", spec.ID, holder)))
		if err != nil {
			return err
		}
		if len(found) > 0 {
			continue
		}
		data, err := json.Marshal(queueEntry{Seq: lateSeq, Holder: holder, Artifact: spec})
		if err != nil {
			return err
		}
		path := filepath.Join(queue, fmt.Sprintf("%06d-%s--%s.json", lateSeq, spec.ID, holder))
		if err := writeAtomic(path, data); err != nil {
			return err
		}
	}
	return nil
}

// Await registers the artifacts and waits until each has a ready marker. It returns a FailedError when the
// fetcher wrote a failed marker, a TimeoutError after timeout and ctx's error when ctx ends.
func Await(ctx context.Context, dir, holder string, specs []Spec, timeout, poll time.Duration) (Stats, error) {
	started := time.Now()
	if err := Register(dir, holder, specs); err != nil {
		return Stats{}, err
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(poll)
	defer tick.Stop()

	pending := append([]Spec(nil), specs...)
	var bytes int64
	var seconds float64
	for {
		var still []Spec
		for _, spec := range pending {
			var f failed
			if readJSON(filepath.Join(dir, spec.ID+".failed"), &f) {
				return Stats{}, &FailedError{ID: spec.ID, Message: f.Error}
			}
			var r ready
			if readJSON(filepath.Join(dir, spec.ID+".ready"), &r) {
				bytes += r.Bytes
				seconds += r.Seconds
				continue
			}
			still = append(still, spec)
		}
		pending = still
		if len(pending) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return Stats{}, ctx.Err()
		case <-deadline.C:
			return Stats{}, &TimeoutError{ID: pending[0].ID, Seconds: int(time.Since(started).Seconds())}
		case <-tick.C:
		}
	}
	stats := Stats{WaitSeconds: time.Since(started).Seconds()}
	if seconds > 0 {
		stats.MBPerSec = float64(bytes) / 1e6 / seconds
	}
	return stats, nil
}

// Release tells the fetcher that holder no longer needs the artifacts.
func Release(dir, holder string, specs []Spec) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	var errs []error
	for _, spec := range specs {
		errs = append(errs, writeAtomic(filepath.Join(dir, fmt.Sprintf("%s--%s.release", spec.ID, holder)), nil))
	}
	return errors.Join(errs...)
}

// writeAtomic writes through a `.tmp` file, so a reader never sees half of it and the fetcher's `*.json` and
// `*.ready` lookups never match the temporary file.
func writeAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// readJSON reports whether path exists and holds JSON; a file the fetcher is still writing counts as absent.
func readJSON(path string, v any) bool {
	data, err := os.ReadFile(path)
	return err == nil && json.Unmarshal(data, v) == nil
}
