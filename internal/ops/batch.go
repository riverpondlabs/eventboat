package ops

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/riverpondlabs/eventboat/internal/fsname"
	"github.com/riverpondlabs/eventboat/internal/verify"
)

// batchItem is one verified document of a batch deploy: the content is kept
// because deployLocked hashes the submitted bytes.
type batchItem struct {
	content string
	res     *verify.Result
}

// verifyBatch runs verification and the execution policy for every document
// BEFORE any write. One invalid document rejects the whole batch and reports
// every rejection at once, so a release either starts as a set or not at all.
func (s *Service) verifyBatch(contents []string) ([]batchItem, error) {
	if len(contents) == 0 {
		return nil, errors.New("deploy batch: at least one config is required")
	}
	deployDir := filepath.Join(s.opts.DataDir, "pipelines")
	items := make([]batchItem, 0, len(contents))
	seen := map[string]bool{}
	var rejects []string
	for i, content := range contents {
		res := verify.Bytes(fmt.Sprintf("submitted-%d.yaml", i+1), []byte(content), deployDir, s.reg, verify.Options{})
		if res.Pipeline == nil {
			rejects = append(rejects, fmt.Sprintf("document %d: verify failed:\n%s", i+1, res.Diagnostics.ErrorLines()))
			continue
		}
		name := res.Config.Key()
		if seen[name] {
			rejects = append(rejects, fmt.Sprintf("document %d: pipeline %q is declared more than once", i+1, name))
			continue
		}
		if err := s.checkExecPolicy(res.Config); err != nil {
			rejects = append(rejects, fmt.Sprintf("document %d: %v", i+1, err))
			continue
		}
		seen[name] = true
		items = append(items, batchItem{content: content, res: res})
	}
	if len(rejects) > 0 {
		return nil, fmt.Errorf("deploy batch rejected, nothing was applied:\n%s", strings.Join(rejects, "\n"))
	}
	return items, nil
}

// deployedSnapshot is the deployed copy of one pipeline before a batch starts:
// compensation restores these exact bytes (or removes a pipeline that did not
// exist). It is nil-safe: exists=false means "not deployed".
type deployedSnapshot struct {
	bytes  []byte
	exists bool
}

func readSnapshot(file string) deployedSnapshot {
	raw, err := os.ReadFile(file)
	if err != nil {
		return deployedSnapshot{}
	}
	return deployedSnapshot{bytes: raw, exists: true}
}

// DeployAll deploys a set of pipeline documents as one release. Every document
// is verified (and checked against the execution policy) before anything is
// written, so an invalid document rejects the whole batch. Documents then
// deploy in input order; if one fails midway, the pipelines already applied are
// restored to the bytes they had before the call and ones that did not exist
// are removed — a compensating transaction, because each pipeline is its own
// engine and cross-process atomicity is impossible. A pipeline that fails
// before it starts is restored the same way, so a failed batch leaves the
// deployment as it was found (or reports why it could not, when the rollback
// itself fails, e.g. a store lease held elsewhere).
func (s *Service) DeployAll(ctx context.Context, contents []string) ([]map[string]any, error) {
	items, err := s.verifyBatch(contents)
	if err != nil {
		return nil, err
	}
	deployDir := filepath.Join(s.opts.DataDir, "pipelines")
	if err := os.MkdirAll(deployDir, 0o755); err != nil {
		return nil, err
	}
	names := make([]string, len(items))
	snaps := make([]deployedSnapshot, len(items))
	for i, it := range items {
		names[i] = it.res.Config.Key()
		snaps[i] = readSnapshot(filepath.Join(deployDir, fsname.KeyBase(names[i])+".yaml"))
	}

	summaries := make([]map[string]any, 0, len(items))
	for i, it := range items {
		summary, err := s.deployVerified(ctx, it.res, it.content)
		if err == nil {
			summaries = append(summaries, summary)
			continue
		}
		restored, restoreErr := s.restoreBatch(ctx, names[:i+1], snaps[:i+1])
		msg := fmt.Sprintf("deploy batch: pipeline %q (document %d of %d) failed: %v", names[i], i+1, len(items), err)
		if restored > 0 {
			msg += fmt.Sprintf("; restored %d previously deployed pipeline(s)", restored)
		}
		if restoreErr != nil {
			msg += "; restoring the previous deployment also failed: " + restoreErr.Error()
		}
		return nil, errors.New(msg)
	}
	return summaries, nil
}

// DryRunDeployAll is the read-only batch counterpart: every document is
// verified first (the same all-or-nothing gate) and then diffed without
// writing or restarting anything.
func (s *Service) DryRunDeployAll(contents []string) ([]map[string]any, error) {
	items, err := s.verifyBatch(contents)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(items))
	for _, it := range items {
		out = append(out, s.dryRunVerified(it.res, it.content))
	}
	return out, nil
}

// restoreBatch rolls the applied prefix back in reverse order. The failing
// document is included: deployLocked may already have replaced its file before
// the failure. New pipelines are removed (their store is retained, like
// Remove); existing ones are redeployed from the snapshot after verifying it
// again — no write path bypasses verification.
func (s *Service) restoreBatch(ctx context.Context, names []string, snaps []deployedSnapshot) (int, error) {
	deployDir := filepath.Join(s.opts.DataDir, "pipelines")
	restored := 0
	var failures []string
	for i := len(names) - 1; i >= 0; i-- {
		name, snap := names[i], snaps[i]
		if !snap.exists {
			// The batch created it; removing it restores the pre-batch state
			// (counted separately from restoring an existing deployment).
			if err := s.removeBatchPipeline(name, deployDir); err != nil {
				failures = append(failures, fmt.Sprintf("%s: %v", name, err))
			}
			continue
		}
		res := verify.Bytes("restore.yaml", snap.bytes, deployDir, s.reg, verify.Options{})
		if res.Pipeline == nil {
			failures = append(failures, fmt.Sprintf("%s: previous config no longer verifies:\n%s", name, res.Diagnostics.ErrorLines()))
			continue
		}
		if _, err := s.deployVerified(ctx, res, string(snap.bytes)); err != nil {
			failures = append(failures, fmt.Sprintf("%s: %v", name, err))
			continue
		}
		restored++
	}
	if len(failures) > 0 {
		return restored, errors.New(strings.Join(failures, "; "))
	}
	return restored, nil
}

// removeBatchPipeline removes an instance the batch created, or — when the
// failed deploy wrote a file but never installed an instance — deletes the
// regular files it left. Directories are left alone: a path that is not a file
// was not written by us.
func (s *Service) removeBatchPipeline(name, deployDir string) error {
	if _, err := s.of(name); err == nil {
		return s.Remove(name)
	}
	for _, file := range []string{filepath.Join(deployDir, fsname.KeyBase(name)+".yaml"), filepath.Join(deployDir, fsname.KeyBase(name)+".yaml.previous")} {
		info, err := os.Lstat(file)
		if err != nil {
			continue
		}
		if info.IsDir() {
			continue
		}
		if err := os.Remove(file); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}
