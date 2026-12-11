package ops

import "time"

// reloadFailure is the outcome of the last directory reload (SIGHUP) attempt
// that failed for one pipeline. A reload failure is not an instance failure:
// the previously deployed pipeline keeps running its verified config, so the
// status stays `running` and this record answers the separate question "the
// new config did not take effect, and why". It is cleared by the next
// successful Deploy/Rollback/Remove of the same name (any write path) and by
// a reload that finds the file unchanged.
type reloadFailure struct {
	err string
	at  time.Time
}

// RecordReloadFailure stores the last failed reload attempt for a pipeline.
// The reload loop calls it only when the file's pipeline name is known — a
// document too broken to yield a name cannot be attributed, and stays on
// stderr.
func (s *Service) RecordReloadFailure(name, msg string) {
	if name == "" {
		return
	}
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	if s.reloadErrs == nil {
		s.reloadErrs = map[string]reloadFailure{}
	}
	s.reloadErrs[name] = reloadFailure{err: msg, at: s.opts.Clock()}
}

// ClearReloadFailure drops a stale reload failure after the pipeline's
// deployed bytes match the source file again, or after any successful write.
func (s *Service) ClearReloadFailure(name string) {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	delete(s.reloadErrs, name)
}

// lastReloadFailure reads the record for the status snapshot. The caller may
// hold s.mu: this lock is never taken before s.mu anywhere, so the order
// s.mu → reloadMu is consistent.
func (s *Service) lastReloadFailure(name string) (reloadFailure, bool) {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	f, ok := s.reloadErrs[name]
	return f, ok
}
