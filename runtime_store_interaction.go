package openlinker

import (
	"os"
	"path/filepath"
)

const (
	interactionSpoolKind      = "run_interaction"
	interactionSpoolDirectory = "interaction-spool"
)

type interactionStore interface {
	persistInteraction(AttemptIdentity, runtimeInteractionMessage) error
	retireInteraction(AttemptIdentity, string) error
}

type interactionSpoolRecord struct {
	Version  int                       `json:"version"`
	Identity AttemptIdentity           `json:"identity"`
	Message  runtimeInteractionMessage `json:"message"`
}

func (r interactionSpoolRecord) valid() bool {
	m := r.Message
	return r.Version == spoolRecordVersion && r.Identity.validate() == nil && m.AttemptIdentity == sdkAttemptIdentity(r.Identity) &&
		m.Request != nil && m.Action == "submit" && validRuntimeUUID(m.RequestID) && m.PolicyVersion > 0 && m.ArgsBinding == "" && m.RemainingMS == 0
}

func (s *FileRuntimeStore) persistInteraction(id AttemptIdentity, m runtimeInteractionMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.readyLocked(); err != nil {
		return err
	}
	record := interactionSpoolRecord{Version: spoolRecordVersion, Identity: id, Message: m}
	if !record.valid() {
		return ErrRuntimeRecordCorrupt
	}
	entry, err := s.assignmentForAttemptLocked(id.AttemptID)
	if err != nil {
		return err
	}
	if entry.Record.Identity != id || entry.Record.State != AssignmentStateStarted {
		return ErrAssignmentTransition
	}
	path := s.spoolRecordPath(interactionSpoolKind, id.AttemptID, m.RequestID)
	raw, err := sealRuntimeRecord(s.key, headerForAttempt(interactionSpoolKind, m.RequestID, id), record)
	if err != nil {
		return err
	}
	if err = s.ensureSpoolWriteLocked(path, int64(len(raw))); err != nil {
		return err
	}
	if err = atomicWriteDurable(path, raw, 0600, s.hook); err != nil {
		s.poisoned = err
		return err
	}
	if err = s.trackSpoolFileLocked(path, int64(len(raw))); err != nil {
		s.poisoned = err
		return err
	}
	return nil
}

func (s *FileRuntimeStore) retireInteraction(id AttemptIdentity, request string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.readyLocked(); err != nil {
		return err
	}
	path := s.spoolRecordPath(interactionSpoolKind, id.AttemptID, request)
	if _, exists := s.spoolSizes[path]; !exists {
		return ErrSpoolRecordNotFound
	}
	if err := s.removeSpoolFileLocked(path); err != nil {
		s.poisoned = err
		return err
	}
	return nil
}

func (s *FileRuntimeStore) recoverInteractions(startSession bool) error {
	dir := filepath.Join(s.dataDir, interactionSpoolDirectory)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	corrupt := &RuntimeRecordError{Kind: "interaction spool", Reason: ErrRuntimeRecordCorrupt}
	for _, entry := range entries {
		if !entry.Type().IsRegular() || filepath.Ext(entry.Name()) != spoolRecordExtension {
			return corrupt
		}
		path := filepath.Join(dir, entry.Name())
		raw, err := readBoundedFile(path, spoolDiskRecordMax)
		if err != nil {
			return corrupt
		}
		var r interactionSpoolRecord
		header, err := openRuntimeRecord(s.key, raw, interactionSpoolKind, &r)
		if err != nil || !r.valid() || r.Identity.WorkerID != s.workerID ||
			!headerMatchesAttempt(header, interactionSpoolKind, r.Message.RequestID, r.Identity) ||
			s.spoolRecordPath(interactionSpoolKind, r.Identity.AttemptID, r.Message.RequestID) != path {
			return corrupt
		}
		if err = s.trackSpoolFileLocked(path, int64(len(raw))); err != nil {
			return err
		}
	}
	if startSession {
		for _, entry := range entries {
			if err = s.removeSpoolFileLocked(filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}
