//go:build windows && amd64

package offline

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func numberedChunk(index int) preparedChunk {
	return preparedChunk{inputs: []preparedInput{{id: strconv.Itoa(index)}}}
}

func awaitPreparation(signal <-chan struct{}) error {
	select {
	case <-signal:
		return nil
	case <-time.After(5 * time.Second):
		return errors.New("timed out waiting for preparation")
	}
}

func TestPreparedChunksOverlapOneAheadAndConsumeInOrder(t *testing.T) {
	nextStarted, allowNext, thirdStarted := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var prepared atomic.Int32
	var consumed []string
	err := runPreparedChunks(context.Background(), 3, true, func(index int) preparedChunk {
		prepared.Add(1)
		if index == 1 {
			close(nextStarted)
			if err := awaitPreparation(allowNext); err != nil {
				return preparedChunk{fatal: err}
			}
		}
		if index == 2 {
			close(thirdStarted)
		}
		return numberedChunk(index)
	}, func(chunk preparedChunk) error {
		if chunk.fatal != nil {
			return chunk.fatal
		}
		id := chunk.inputs[0].id
		if id == "0" {
			defer close(allowNext)
			if err := awaitPreparation(nextStarted); err != nil {
				return err
			}
			select {
			case <-thirdStarted:
				return errors.New("prepared beyond the one-chunk lookahead")
			default:
			}
		}
		consumed = append(consumed, id)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if prepared.Load() != 3 || !reflect.DeepEqual(consumed, []string{"0", "1", "2"}) {
		t.Fatalf("prepared=%d consumed=%v", prepared.Load(), consumed)
	}
}

func TestPreparedChunksSynchronousModeHasNoSpeculativeReads(t *testing.T) {
	prepared, consumed := 0, 0
	err := runPreparedChunks(context.Background(), 3, false, func(index int) preparedChunk {
		if prepared != consumed {
			t.Error("read before previous reservation/commit")
		}
		prepared++
		return numberedChunk(index)
	}, func(chunk preparedChunk) error { consumed++; return nil })
	if err != nil || consumed != 3 {
		t.Fatalf("consumed=%d err=%v", consumed, err)
	}
}

func TestPreparedChunksWriterFailureDrainsFutureAndWinsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nextStarted, allowNext, failed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	writerErr := errors.New("writer failed")
	result := make(chan error, 1)
	go func() {
		result <- runPreparedChunks(ctx, 3, true, func(index int) preparedChunk {
			if index == 1 {
				close(nextStarted)
				if err := awaitPreparation(allowNext); err != nil {
					return preparedChunk{fatal: err}
				}
			}
			return numberedChunk(index)
		}, func(chunk preparedChunk) error {
			if err := awaitPreparation(nextStarted); err != nil {
				return err
			}
			cancel()
			close(failed)
			return writerErr
		})
	}()
	if err := awaitPreparation(failed); err != nil {
		close(allowNext)
		t.Fatal(err)
	}
	select {
	case err := <-result:
		close(allowNext)
		t.Fatalf("returned before draining future: %v", err)
	default:
	}
	close(allowNext)
	if err := <-result; !errors.Is(err, writerErr) {
		t.Fatalf("writer error lost: %v", err)
	}
}

func TestPreparedChunksCancellationCommitsActiveAndDiscardsFuture(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	nextStarted := make(chan struct{})
	var prepared atomic.Int32
	consumed := 0
	err := runPreparedChunks(ctx, 3, true, func(index int) preparedChunk {
		prepared.Add(1)
		if index == 1 {
			close(nextStarted)
		}
		return numberedChunk(index)
	}, func(chunk preparedChunk) error {
		if err := awaitPreparation(nextStarted); err != nil {
			return err
		}
		consumed++
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || consumed != 1 || prepared.Load() != 2 {
		t.Fatalf("consumed=%d prepared=%d err=%v", consumed, prepared.Load(), err)
	}
}

func TestPreparedChunksCancellationDuringInitialPreparationFinishesChunk(t *testing.T) {
	for _, count := range []int{1, 2} {
		ctx, cancel := context.WithCancel(context.Background())
		consumed := 0
		err := runPreparedChunks(ctx, count, true, func(index int) preparedChunk {
			cancel()
			return numberedChunk(index)
		}, func(chunk preparedChunk) error { consumed++; return nil })
		if consumed != 1 || count == 1 && err != nil || count == 2 && !errors.Is(err, context.Canceled) {
			t.Fatalf("count=%d consumed=%d err=%v", count, consumed, err)
		}
	}
}

func TestPreparedChunksFatalPreparationIsObservedInOrder(t *testing.T) {
	fatal := errors.New("unreadable input")
	var prepared atomic.Int32
	var consumed []string
	err := runPreparedChunks(context.Background(), 3, true, func(index int) preparedChunk {
		prepared.Add(1)
		chunk := numberedChunk(index)
		if index == 1 {
			chunk.fatal = fatal
		}
		return chunk
	}, func(chunk preparedChunk) error {
		if chunk.fatal != nil {
			return chunk.fatal
		}
		consumed = append(consumed, chunk.inputs[0].id)
		return nil
	})
	if !errors.Is(err, fatal) || prepared.Load() != 2 || !reflect.DeepEqual(consumed, []string{"0"}) {
		t.Fatalf("prepared=%d consumed=%v err=%v", prepared.Load(), consumed, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	err = runPreparedChunks(ctx, 2, true, func(index int) preparedChunk {
		cancel()
		return preparedChunk{fatal: fatal}
	}, func(chunk preparedChunk) error { return chunk.fatal })
	if !errors.Is(err, fatal) {
		t.Fatalf("active preparation error lost to cancellation: %v", err)
	}
}

func TestConsumeInputsRollsBackChunkAndPreservesPreparationTime(t *testing.T) {
	g := temporaryIngester(t)
	g.stats.Processed, g.stats.Normalization = 7, .25
	if err := g.db.Script(`CREATE TRIGGER fail_checkpoint BEFORE INSERT ON inputs BEGIN SELECT RAISE(ABORT,'fixture writer failure'); END;`); err != nil {
		t.Fatal(err)
	}
	id := Digest([]byte("fixture\x001/2026"))
	chunk := preparedChunk{seconds: .5, inputs: []preparedInput{{path: "fixture.json", sha: "input-sha", id: id, result: Normalized{CaseID: id, Case: Row{"case_id": id, "case_number": "1/2026", "court_name": "fixture", "registration_date": "2026-01-01"}}}}}
	if err := g.consumeInputs(chunk, false); err == nil {
		t.Fatal("writer failure was accepted")
	}
	if g.stats.Processed != 7 || g.stats.Normalization != .75 {
		t.Fatalf("rollback changed counters: %+v", g.stats)
	}
	rows, err := g.db.Query("SELECT (SELECT COUNT(*) FROM cases),(SELECT COUNT(*) FROM inputs)")
	if err != nil || !reflect.DeepEqual(rows, [][]any{{int64(0), int64(0)}}) {
		t.Fatalf("partial chunk escaped: %v %v", rows, err)
	}
}
