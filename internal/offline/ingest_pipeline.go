package offline

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type preparedChunk struct {
	inputs  []preparedInput
	seconds float64
	fatal   error
}

type preparationFuture struct {
	done  chan struct{}
	chunk preparedChunk
}

// runPreparedChunks overlaps at most one next preparation with the current
// consume call. Only consume owns SQLite, reservations and stats. A future is
// always joined before returning, including on a writer error or cancellation.
// Limited runs use the synchronous path to preserve reservation/read order.
func runPreparedChunks(ctx context.Context, count int, overlap bool, prepare func(int) preparedChunk, consume func(preparedChunk) error) error {
	if count == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var future *preparationFuture
	defer func() {
		if future != nil {
			<-future.done
		}
	}()
	current := prepare(0)
	for i := 0; ; i++ {
		if overlap && i+1 < count && current.fatal == nil && ctx.Err() == nil {
			next := &preparationFuture{done: make(chan struct{})}
			future = next
			go func(index int) {
				next.chunk = prepare(index)
				close(next.done)
			}(i + 1)
		}
		if err := consume(current); err != nil {
			return err
		}
		if i+1 == count {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// Cancellation after this boundary still completes the adopted chunk,
		// matching the former prepare-then-commit loop. Speculative work after
		// a canceled active write is instead drained without being committed.
		if future == nil {
			current = prepare(i + 1)
		} else {
			<-future.done
			current = future.chunk
			future = nil
		}
	}
}

// known and paths are immutable. Limited runs are synchronous: their allowed
// reservation map cannot be read concurrently with the writer changing it.
func (g *ingester) prepareInputs(paths []string, known map[string]string, live, sidecar bool) preparedChunk {
	started := time.Now()
	prepared := make([]preparedInput, len(paths))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < min(g.opts.Workers, len(paths)); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				p := &prepared[i]
				p.path = paths[i]
				p.id = strings.TrimSuffix(filepath.Base(p.path), ".json")
				if g.opts.Limit > 0 && len(g.allowed) >= g.opts.Limit && !g.allowed[p.id] {
					p.excluded = true
					continue
				}
				raw, e := os.ReadFile(p.path)
				if e != nil {
					p.err, p.fatal = e, true
					continue
				}
				p.sha = Digest(raw)
				if known[p.path] == p.sha && (g.opts.Limit == 0 || sidecar) {
					p.unchanged = true
					continue
				}
				if sidecar {
					p.raw = raw
					continue
				}
				record, e := decodeJSON(raw)
				if e != nil {
					p.err = e
					continue
				}
				reg := stringValue(objectValue(record["listing"])["register_date"])
				if live {
					reg = stringValue(record["registration_date"])
				}
				if reg < g.opts.From || reg >= g.opts.To {
					p.skipped = true
					continue
				}
				if known[p.path] == p.sha {
					p.unchanged = true
					continue
				}
				p.result, p.err = g.normalizer.normalizeCaseDecoded(p.path, record, live)
			}
		}()
	}
	for i := range prepared {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	chunk := preparedChunk{inputs: prepared, seconds: time.Since(started).Seconds()}
	for _, p := range prepared {
		if p.fatal {
			chunk.fatal = p.err
			break
		}
	}
	return chunk
}

func (g *ingester) consumeInputs(chunk preparedChunk, sidecar bool) error {
	g.stats.Normalization += chunk.seconds
	if chunk.fatal != nil {
		return chunk.fatal
	}
	writeStart := time.Now()
	before := g.stats
	if err := g.db.Exec("BEGIN IMMEDIATE"); err != nil {
		return err
	}
	writeErr := func() error {
		if !sidecar {
			if err := g.applyChunk(chunk.inputs); err != nil {
				return err
			}
			return g.db.Exec("COMMIT")
		}
		for _, p := range chunk.inputs {
			if p.excluded {
				continue
			}
			if p.skipped {
				g.stats.Skipped++
				continue
			}
			if p.unchanged {
				g.stats.Unchanged++
				continue
			}
			if err := g.sidecar(p.path, p.sha, p.raw); err != nil {
				return err
			}
		}
		return g.db.Exec("COMMIT")
	}()
	if writeErr != nil {
		g.db.Exec("ROLLBACK")
		g.stats = before
		return writeErr
	}
	g.stats.Writer += time.Since(writeStart).Seconds()
	g.report()
	return nil
}
