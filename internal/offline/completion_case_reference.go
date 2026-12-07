package offline

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"sync"
)

// One lazy, bounded reference worker handles exceptional raw cases. It never
// rebuilds the frame or discards results already reduced by the coordinator.
// CommandContext terminates it even while a request is blocked in a pipe read.
type completionCaseReference struct {
	mu      sync.Mutex
	ctx     context.Context
	opts    CompletionOptions
	command *exec.Cmd
	input   io.WriteCloser
	output  *bufio.Scanner
	counts  map[string]int
}

func (r *completionCaseReference) evaluate(cid string, facts CompletionFacts, stores []CompletionStore, reason string) (CompletionCaseResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var result CompletionCaseResult
	if err := r.ctx.Err(); err != nil {
		return result, err
	}
	if r.command == nil {
		command := exec.CommandContext(r.ctx, r.opts.ReferencePython, "-u", r.opts.ReferenceScript, "--case-worker")
		input, err := command.StdinPipe()
		if err != nil {
			return result, err
		}
		output, err := command.StdoutPipe()
		if err != nil {
			input.Close()
			return result, err
		}
		command.Stderr = r.opts.Diagnostics
		if err = command.Start(); err != nil {
			input.Close()
			output.Close()
			return result, err
		}
		r.command, r.input, r.output = command, input, bufio.NewScanner(output)
		r.output.Buffer(make([]byte, 64<<10), 16<<20)
	}
	selected := []Row{}
	for _, store := range stores {
		selected = append(selected, Row{"directory": store.Directory, "record": store.RecordIDs[cid], "side": store.SideIDs[cid]})
	}
	request := Row{"case_id": cid, "facts": []string{facts.Court, facts.Number, facts.Registration, facts.URL}, "stores": selected, "verify_objects": r.opts.VerifyObjects}
	if err := json.NewEncoder(r.input).Encode(request); err != nil {
		if r.ctx.Err() != nil {
			return result, r.ctx.Err()
		}
		return result, fmt.Errorf("completion case reference request: %w", err)
	}
	if !r.output.Scan() {
		if r.ctx.Err() != nil {
			return result, r.ctx.Err()
		}
		if errors.Is(r.output.Err(), bufio.ErrTooLong) {
			return result, &CompletionReferenceRequired{Reason: "large reference case response requires whole-report resource path"}
		}
		return result, fmt.Errorf("completion case reference response: %v", r.output.Err())
	}
	raw := r.output.Bytes()
	if err := completionJSONPreflight(raw); err != nil {
		return result, err
	}
	var response struct {
		Result     *CompletionCaseResult `json:"result"`
		ErrorClass string                `json:"error_class"`
		Error      string                `json:"error"`
	}
	if err := json.Unmarshal(raw, &response); err != nil {
		return result, err
	}
	if response.ErrorClass != "" {
		return result, &completionError{response.ErrorClass, response.Error}
	}
	if response.Result == nil || response.Result.Coverage == nil {
		return result, errors.New("invalid completion case reference result")
	}
	if r.counts == nil {
		r.counts = map[string]int{}
	}
	r.counts[reason]++
	return *response.Result, nil
}

func (r *completionCaseReference) stats() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	counts := map[string]int{}
	for k, v := range r.counts {
		counts[k] = v
	}
	return counts
}

func (r *completionCaseReference) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.command != nil {
		r.input.Close()
		// All completed requests have a response. Kill also covers an early
		// ordered failure while later requests were still being evaluated.
		r.command.Process.Kill()
		r.command.Wait()
	}
}
