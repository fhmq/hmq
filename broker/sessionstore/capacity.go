package sessionstore

import (
	"container/heap"
	"encoding/json"
	"errors"
	"time"

	"github.com/fhmq/hmq/v4/broker/storage"
)

var ErrQuota = errors.New("sessionstore: pending message quota exceeded")

// Limits are per session. A zero dimension is unlimited.
type Limits struct {
	MaxPendingMessages int   `json:"maxPendingMessages,omitempty"`
	MaxPendingBytes    int64 `json:"maxPendingBytes,omitempty"`
}

func (l Limits) Enabled() bool { return l != (Limits{}) }
func (l Limits) Valid() bool   { return l.MaxPendingMessages >= 0 && l.MaxPendingBytes >= 0 }

type Usage struct {
	Messages int   `json:"messages"`
	Bytes    int64 `json:"bytes"`
}

type Capacity struct {
	Sessions       int        `json:"sessions"`
	Queued         Usage      `json:"queued"`
	Outbound       Usage      `json:"outboundInflight"`
	InboundQoS2    Usage      `json:"inboundQos2"`
	OldestQueuedAt *time.Time `json:"oldestQueuedAt,omitempty"`
}

func messageBytes(m Message) int64 {
	// Charge topic, payload and serialized MQTT 5 metadata, not Go heap
	// overhead or the encoded WAL record.
	size, err := messageReadBytes(m, int(^uint(0)>>1))
	if err != nil {
		return int64(len(m.Topic)) + int64(len(m.Payload))
	}
	return int64(len(m.Topic)) + int64(size)
}

func (u *Usage) add(message Message) {
	u.Messages++
	u.Bytes += messageBytes(message)
}

func (u *Usage) remove(message Message) {
	u.Messages--
	u.Bytes -= messageBytes(message)
}

// A lower limit must not strand already durable messages. Allow transitions
// that do not grow a dimension which is already over its configured limit.
func (l Limits) admits(before, after Usage) bool {
	return (l.MaxPendingMessages == 0 || after.Messages <= max(l.MaxPendingMessages, before.Messages)) &&
		(l.MaxPendingBytes == 0 || after.Bytes <= max(l.MaxPendingBytes, before.Bytes))
}

func (s *Store) Capacity() Capacity {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.metrics
	if len(s.oldest.items) != 0 {
		t := s.oldest.items[0].at
		c.OldestQueuedAt = &t
	}
	return c
}

type usageChange struct{ q, out, in Usage }

func (u usageChange) total() Usage {
	total := u.q
	total.merge(u.out, 1)
	total.merge(u.in, 1)
	return total
}

func deltaUsage(ok bool, messages int, bytes int64) (u Usage) {
	if ok {
		return Usage{messages, bytes}
	}
	return u
}

func (u *Usage) merge(other Usage, sign int) {
	u.Messages += sign * other.Messages
	u.Bytes += int64(sign) * other.Bytes
}

func stateUsage(st *State) (u usageChange) {
	if st == nil {
		return
	}
	for _, m := range st.Queue {
		u.q.add(m)
	}
	for _, m := range st.Inflight {
		u.out.add(m.Message)
	}
	for _, m := range st.Inbound {
		u.in.add(m)
	}
	return
}

func batchUsage(old, next *State, b *Batch) (u usageChange) {
	for i, m := range old.Queue[:b.Remove+len(b.Move)] {
		u.q.remove(m)
		if i >= b.Remove {
			u.out.add(m)
		}
	}
	for _, m := range b.Enqueue {
		u.q.add(m)
	}
	for _, m := range b.Start {
		u.out.add(m)
	}
	for _, m := range b.Receive {
		u.in.add(m)
	}
	seen := make(map[uint16]struct{}, len(b.Acks))
	for _, a := range b.Acks {
		if _, ok := seen[a.PacketID]; ok {
			continue
		}
		seen[a.PacketID] = struct{}{}
		if item, ok := old.Inflight[a.PacketID]; ok {
			if current, ok := next.Inflight[a.PacketID]; !ok || current.Sequence != item.Sequence {
				u.out.remove(item.Message)
			}
		}
	}
	return
}

type timeItem struct {
	id    string
	at    time.Time
	index int
}

type timeIndex struct {
	items []*timeItem
	byID  map[string]*timeItem
}

func (h timeIndex) Len() int { return len(h.items) }
func (h timeIndex) Less(i, j int) bool {
	a, b := h.items[i], h.items[j]
	if a.at.Equal(b.at) {
		return a.id < b.id
	}
	return a.at.Before(b.at)
}
func (h timeIndex) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].index, h.items[j].index = i, j
}
func (h *timeIndex) Push(v any) {
	x := v.(*timeItem)
	x.index = len(h.items)
	h.items = append(h.items, x)
}
func (h *timeIndex) Pop() any {
	n := len(h.items) - 1
	x := h.items[n]
	h.items[n] = nil
	h.items = h.items[:n]
	return x
}
func (h *timeIndex) set(id string, at time.Time) {
	prior := h.byID[id]
	if at.IsZero() {
		if prior != nil {
			heap.Remove(h, prior.index)
			delete(h.byID, id)
		}
	} else if prior == nil {
		if h.byID == nil {
			h.byID = make(map[string]*timeItem)
		}
		item := &timeItem{id: id, at: at}
		h.byID[id] = item
		heap.Push(h, item)
	} else if !prior.at.Equal(at) {
		prior.at = at
		heap.Fix(h, prior.index)
	}
}

type queueTimes struct {
	queued, expires               time.Time
	removedQueued, removedExpires time.Time
}

func earlier(a, b time.Time) time.Time {
	if a.IsZero() || !b.IsZero() && b.Before(a) {
		return b
	}
	return a
}

func queuedTimes(messages []Message) (q queueTimes) {
	for _, m := range messages {
		q.queued = earlier(q.queued, m.QueuedAt)
		if m.Metadata != nil {
			q.expires = earlier(q.expires, m.Metadata.ExpiresAt)
		}
	}
	return
}

func batchTimes(removed, added []Message) queueTimes {
	r, a := queuedTimes(removed), queuedTimes(added)
	a.removedQueued, a.removedExpires = r.queued, r.expires
	return a
}

func deliveryIf(ok bool, m Message) []Message {
	if ok {
		return []Message{m}
	}
	return nil
}

func (s *Store) install(id string, e entry, u usageChange, full bool, t queueTimes) {
	prior, exists := s.entries[id]
	old := prior.state
	if exists && (old == nil || old.Transient) {
		s.legacy--
	}
	if e.state == nil || e.state.Transient {
		s.legacy++
	}
	if old == nil && e.state != nil {
		s.metrics.Sessions++
	} else if old != nil && e.state == nil {
		s.metrics.Sessions--
	}
	if full {
		before := stateUsage(old)
		u = stateUsage(e.state)
		e.pending = u.total()
		u.q.merge(before.q, -1)
		u.out.merge(before.out, -1)
		u.in.merge(before.in, -1)
	}
	s.metrics.Queued.merge(u.q, 1)
	s.metrics.Outbound.merge(u.out, 1)
	s.metrics.InboundQoS2.merge(u.in, 1)
	s.entries[id] = e
	if e.state == nil {
		s.oldest.set(id, time.Time{})
		s.expiry.set(id, time.Time{})
		return
	}
	oldest, expiry := s.oldest.byID[id], s.expiry.byID[id]
	if full || oldest != nil && oldest.at.Equal(t.removedQueued) || expiry != nil && expiry.at.Equal(t.removedExpires) {
		t = queuedTimes(e.state.Queue)
	} else {
		if oldest != nil {
			t.queued = earlier(t.queued, oldest.at)
		}
		if expiry != nil {
			t.expires = earlier(t.expires, expiry.at)
		}
	}
	s.oldest.set(id, t.queued)
	s.expiry.set(id, t.expires)
}

const expireSessionsPerBatch = 32

func (s *Store) expiresBy(at time.Time) bool {
	return s.expiry.Len() != 0 && !s.expiry.items[0].at.After(at)
}

func (s *Store) HasExpired(at time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expiresBy(at)
}

// HoldExpiry protects a standalone CONNECT transaction until it can no longer
// roll back its session version. The caller serializes holds for this ID.
func (s *Store) HoldExpiry(id string) func() {
	s.mu.Lock()
	if s.expiryHeld == nil {
		s.expiryHeld = make(map[string]bool)
	}
	s.expiryHeld[id] = true
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		delete(s.expiryHeld, id)
		s.mu.Unlock()
	}
}

func (s *Store) expiredIDs(at time.Time) []string {
	var selected []string
	var held []*timeItem
	for len(selected) < expireSessionsPerBatch && s.expiresBy(at) {
		item := heap.Pop(&s.expiry).(*timeItem)
		held = append(held, item)
		if !s.expiryHeld[item.id] {
			selected = append(selected, item.id)
		}
	}
	for _, item := range held {
		heap.Push(&s.expiry, item)
	}
	return selected
}

// ExpireQueued removes only undelivered messages. The cutoff, recorded in
// the WAL/Raft command, is identical during replay.
func (s *Store) ExpireQueued(at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return storage.ErrClosed
	}
	if s.failed != nil {
		return s.failed
	}
	ids := s.expiredIDs(at)
	if len(ids) == 0 {
		return nil
	}
	version := s.sequence + 1
	if at.IsZero() || version == 0 {
		return ErrInvalid
	}
	if s.log != nil {
		data, err := json.Marshal(record{Format: 7, At: at.UTC(), Sequence: version, ExpireIDs: ids})
		if err != nil {
			return err
		}
		if err := s.append(data); err != nil {
			s.failed = err
			return err
		}
	}
	for _, id := range ids {
		s.expireSession(id, at, version)
	}
	s.sequence = version
	return nil
}

func (s *Store) expireSession(id string, at time.Time, version uint64) bool {
	item := s.expiry.byID[id]
	if item == nil || item.at.After(at) {
		return false
	}
	e := s.entries[id]
	next := *e.state
	next.Queue = e.state.Queue[:0]
	var removed Usage
	for _, m := range e.state.Queue {
		if m.Metadata != nil && !m.Metadata.ExpiresAt.IsZero() && !m.Metadata.ExpiresAt.After(at) {
			removed.remove(m)
		} else {
			next.Queue = append(next.Queue, m)
		}
	}
	clear(e.state.Queue[len(next.Queue):])
	e.pending.merge(removed, 1)
	t := queueTimes{removedExpires: item.at}
	s.install(id, entry{version, &next, e.pending}, usageChange{q: removed}, false, t)
	s.notify(id)
	return true
}
