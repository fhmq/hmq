package sessionstore

import "time"

// SetChangeHook reports queue additions and ownership changes. The hook runs
// under the store lock and must not call back into the store.
func (s *Store) SetChangeHook(hook func(string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.changed = hook
}

func (s *Store) notify(id string) {
	if s.changed != nil {
		s.changed(id)
	}
}

func (s *Store) QueueOwner(id string) (epoch uint64, pending bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st := s.entries[id].state; st != nil {
		return st.Epoch, len(st.Queue) != 0
	}
	return 0, false
}

// MoveHead claims the actual FIFO head and returns the message that was moved.
// A processed but expired head returns an empty message.
func (s *Store) MoveHead(id string, epoch uint64, packetID uint16, at time.Time) (Message, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entries[id]
	if e.state == nil || e.state.Epoch != epoch {
		return Message{}, false, ErrConflict
	}
	if s.closed {
		return Message{}, false, ErrInvalid
	}
	if s.failed != nil {
		return Message{}, false, s.failed
	}
	if len(e.state.Queue) == 0 {
		return Message{}, false, nil
	}
	m := e.state.Queue[0]
	batch := Batch{ExpectedEpoch: &epoch, Move: []uint16{packetID}}
	if m.Metadata != nil && !m.Metadata.ExpiresAt.IsZero() && !m.Metadata.ExpiresAt.After(at) {
		batch.Move, batch.Remove = nil, 1
		m = Message{}
	}
	if _, err := s.apply(id, e.version, batch, Limits{}); err != nil {
		return Message{}, false, err
	}
	return copyMessage(m), true, nil
}

// Resume reads subscriptions and outbound handshakes atomically without
// copying the offline queue, which can grow during CONNECT.
func (s *Store) Resume(id string, epoch uint64) (*State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.entries[id].state
	if st == nil || st.Epoch != epoch {
		return nil, ErrConflict
	}
	view := *st
	view.Queue, view.Inbound = nil, nil
	return clone(&view), nil
}

// Claim is applied in replicated order. New epochs come from a single
// monotonic sequence, so forgetting an ID cannot resurrect its old owner.
func (s *Store) Claim(id string, clean, reset bool) (epoch uint64, present bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.log != nil || s.closed || validate(id, nil) != nil || s.sequence == ^uint64(0) {
		return 0, false, ErrInvalid
	}
	old := s.entries[id]
	present = old.state != nil && !old.state.Transient && !reset && !clean
	s.sequence++
	if clean {
		s.forget(id)
		return 0, false, nil
	}
	epoch = s.sequence
	next := State{Epoch: epoch}
	if present {
		next = *old.state
		next.Epoch = epoch
		s.install(id, entry{s.sequence, &next, old.pending}, usageChange{}, false, queueTimes{})
	} else {
		s.install(id, entry{s.sequence, &next, Usage{}}, usageChange{}, true, queueTimes{})
	}
	s.notify(id)
	return epoch, present, nil
}

func (s *Store) Forget(id string, epoch uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.log != nil || s.closed || s.sequence == ^uint64(0) {
		return ErrInvalid
	}
	if st := s.entries[id].state; st == nil || st.Epoch != epoch {
		return ErrConflict
	}
	s.sequence++
	s.forget(id)
	return nil
}

func (s *Store) forget(id string) {
	if _, ok := s.entries[id]; !ok {
		return
	}
	s.install(id, entry{}, usageChange{}, true, queueTimes{})
	delete(s.entries, id)
	s.legacy--
	s.notify(id)
}

func (s *Store) HasLegacySessions() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.legacy != 0
}

// CollectLegacySessions is a replicated operation, not a local snapshot
// filter: every materialized replica and checkpoint sees the same deletion.
func (s *Store) CollectLegacySessions() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.log != nil || s.closed || s.sequence == ^uint64(0) {
		return ErrInvalid
	}
	if s.legacy != 0 {
		s.sequence++
		for id, e := range s.entries {
			if e.state == nil || e.state.Transient {
				s.forget(id)
			}
		}
	}
	return nil
}
