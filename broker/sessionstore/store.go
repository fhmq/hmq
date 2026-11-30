// Package sessionstore provides an independent, single-node session snapshot store.
package sessionstore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/fhmq/hmq/v4/broker/packets"
	"github.com/fhmq/hmq/v4/broker/storage"
)

var ErrConflict = errors.New("sessionstore: version conflict")
var ErrInvalid = errors.New("sessionstore: invalid state")
var ErrCorrupt = errors.New("sessionstore: invalid log record")

// Message is an unsent offline publication. It intentionally has no packet ID.
type Message struct {
	QueuedAt time.Time                `json:"queued_at,omitzero"`
	Retain   bool                     `json:"retain,omitempty"`
	Topic    string                   `json:"topic"`
	Payload  []byte                   `json:"payload"`
	QoS      byte                     `json:"qos"`
	Metadata *packets.PublishMetadata `json:"metadata,omitempty"`
}

// State is the complete state managed by this package, not a complete MQTT session.
type State struct {
	Epoch         uint64              `json:"epoch,omitempty"`
	Transient     bool                `json:"transient,omitempty"`
	Subscriptions map[string]byte     `json:"subscriptions"`
	Queue         []Message           `json:"queue"`
	Inflight      map[uint16]Inflight `json:"inflight,omitempty"`
	Inbound       map[uint16]Message  `json:"inbound,omitempty"`
	LastSequence  uint64              `json:"last_sequence,omitempty"`
}

// Phase records the outbound MQTT handshake state. A recovered Publish must be
// retransmitted with DUP; a recovered PubRel must be retransmitted as PUBREL.
type Phase string

const (
	Publish Phase = "publish"
	PubRel  Phase = "pubrel"
)

type Inflight struct {
	Message  Message `json:"message"`
	Phase    Phase   `json:"phase"`
	Sequence uint64  `json:"sequence,omitempty"`
}

type Ack struct {
	PacketID uint16 `json:"packet_id"`
	Type     string `json:"type"` // PUBACK, PUBREC, or PUBCOMP
}

type record struct {
	Format       int       `json:"format"`
	Sequence     uint64    `json:"sequence"`
	ClientID     string    `json:"client_id"`
	State        *State    `json:"state"`
	Batch        *Batch    `json:"batch,omitempty"`
	Release      uint16    `json:"release,omitempty"`
	SkipDelivery bool      `json:"skip_delivery,omitempty"`
	Publication  *Message  `json:"publication,omitempty"`
	ExpireIDs    []string  `json:"expire_ids,omitempty"`
	At           time.Time `json:"at,omitzero"`
}

// Batch changes one existing session atomically. Remove first dequeues the
// existing queue prefix, then Enqueue appends messages in order.
type Batch struct {
	ExpectedEpoch       *uint64            `json:"expected_epoch,omitempty"`
	NextEpoch           *uint64            `json:"next_epoch,omitempty"`
	Start               map[uint16]Message `json:"start,omitempty"`
	Receive             map[uint16]Message `json:"receive,omitempty"`
	SetSubscriptions    map[string]byte    `json:"set_subscriptions,omitempty"`
	RemoveSubscriptions []string           `json:"remove_subscriptions,omitempty"`
	Remove              int                `json:"remove,omitempty"`
	Enqueue             []Message          `json:"enqueue,omitempty"`
	// Move assigns packet IDs to the original queue prefix, in order. It
	// cannot be combined with Remove, which discards a queue prefix.
	Move []uint16 `json:"move,omitempty"`
	Acks []Ack    `json:"acks,omitempty"`
}
type entry struct {
	version uint64
	state   *State
	pending Usage // Derived from committed state; rebuilt on replay.
}

type Store struct {
	mu         sync.Mutex
	log        *storage.Log
	sequence   uint64
	entries    map[string]entry // Tombstones retain versions to prevent ABA.
	closed     bool
	failed     error
	limits     Limits
	metrics    Capacity
	oldest     timeIndex
	expiry     timeIndex
	expiryHeld map[string]bool
	changed    func(string)
	legacy     int
}

// NewReplica builds a materialized view whose durability is provided by its
// ordered, replicated command journal, not a separate local WAL.
func NewReplica() *Store {
	return &Store{entries: make(map[string]entry)}
}

func (s *Store) append(data []byte) error {
	if s.log == nil {
		return nil
	}
	return s.log.Append(data)
}

// validSurrogates checks JSON string escapes before encoding/json can replace
// unpaired UTF-16 surrogate escapes with U+FFFD.
func validSurrogates(data []byte) bool {
	inString := false
	for i := 0; i < len(data); i++ {
		if !inString {
			if data[i] == '"' {
				inString = true
			}
			continue
		}
		if data[i] == '"' {
			inString = false
			continue
		}
		if data[i] != '\\' {
			continue
		}
		i++
		if i >= len(data) {
			return false
		}
		if data[i] != 'u' {
			continue
		}
		if i+4 >= len(data) {
			return false
		}
		value, err := strconv.ParseUint(string(data[i+1:i+5]), 16, 16)
		if err != nil {
			return false
		}
		i += 4
		if value >= 0xdc00 && value <= 0xdfff {
			return false
		}
		if value >= 0xd800 && value <= 0xdbff {
			if i+6 >= len(data) || data[i+1] != '\\' || data[i+2] != 'u' {
				return false
			}
			low, err := strconv.ParseUint(string(data[i+3:i+7]), 16, 16)
			if err != nil || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return true
}

func validate(id string, s *State) error {
	if id == "" || !utf8.ValidString(id) {
		return ErrInvalid
	}
	if s == nil {
		return nil
	}
	for filter, qos := range s.Subscriptions {
		if filter == "" || !utf8.ValidString(filter) || qos > 2 {
			return ErrInvalid
		}
	}
	for _, m := range s.Queue {
		if m.Topic == "" || !utf8.ValidString(m.Topic) || m.QoS < 1 || m.QoS > 2 {
			return ErrInvalid
		}
	}
	for id, m := range s.Inbound {
		if id == 0 || m.QoS != 2 || m.Topic == "" || !utf8.ValidString(m.Topic) {
			return ErrInvalid
		}
	}
	seen := make(map[uint64]bool, len(s.Inflight))
	for id, item := range s.Inflight {
		if id == 0 || validate("x", &State{Queue: []Message{item.Message}}) != nil ||
			(item.Phase != Publish && item.Phase != PubRel) || (item.Phase == PubRel && item.Message.QoS != 2) ||
			item.Sequence == 0 || item.Sequence > s.LastSequence || seen[item.Sequence] {
			return ErrInvalid
		}
		seen[item.Sequence] = true
	}
	return nil
}

func applyBatch(id string, state *State, b *Batch, legacy bool) (*State, error) {
	if state != nil && b != nil && b.ExpectedEpoch != nil && *b.ExpectedEpoch != state.Epoch {
		return nil, ErrConflict
	}
	if state == nil || b == nil || b.Remove < 0 || b.Remove > len(state.Queue) ||
		(len(b.Move) > 0 && b.Remove != 0) || len(b.Move) > len(state.Queue) {
		return nil, ErrInvalid
	}
	if err := validate(id, &State{Subscriptions: b.SetSubscriptions, Queue: b.Enqueue}); err != nil {
		return nil, err
	}
	for _, filter := range b.RemoveSubscriptions {
		if filter == "" || !utf8.ValidString(filter) {
			return nil, ErrInvalid
		}
	}
	next := &State{LastSequence: state.LastSequence, Epoch: state.Epoch, Transient: state.Transient}
	next.Inbound = state.Inbound
	if len(b.Receive) > 0 {
		if err := validate(id, &State{Inbound: b.Receive}); err != nil {
			return nil, err
		}
		next.Inbound = make(map[uint16]Message, len(state.Inbound)+len(b.Receive))
		for id, message := range state.Inbound {
			next.Inbound[id] = message
		}
		for id, message := range b.Receive {
			if _, exists := next.Inbound[id]; exists {
				return nil, ErrConflict
			}
			next.Inbound[id] = copyMessage(message)
		}
	}
	if b.NextEpoch != nil {
		if *b.NextEpoch <= state.Epoch {
			return nil, ErrInvalid
		}
		next.Epoch = *b.NextEpoch
	}
	next.Inflight = state.Inflight
	if state.Inflight != nil && (len(b.Acks)+len(b.Move)+len(b.Start) != 0) {
		next.Inflight = make(map[uint16]Inflight, len(state.Inflight))
		for id, item := range state.Inflight {
			next.Inflight[id] = item
		}
	}
	acked := make(map[uint16]bool, len(b.Acks))
	for _, ack := range b.Acks {
		if !legacy && acked[ack.PacketID] {
			return nil, ErrInvalid
		}
		acked[ack.PacketID] = true
		item, ok := next.Inflight[ack.PacketID]
		if !ok {
			return nil, ErrInvalid
		}
		switch {
		case ack.Type == "PUBACK" && item.Message.QoS == 1 && item.Phase == Publish:
			delete(next.Inflight, ack.PacketID)
		case ack.Type == "PUBREC" && item.Message.QoS == 2 && item.Phase == Publish:
			item.Phase = PubRel
			next.Inflight[ack.PacketID] = item
		case ack.Type == "PUBREC_REJECT" && item.Message.QoS == 2 && item.Phase == Publish:
			delete(next.Inflight, ack.PacketID)
		case ack.Type == "PUBCOMP" && item.Message.QoS == 2 && item.Phase == PubRel:
			delete(next.Inflight, ack.PacketID)
		default:
			return nil, ErrInvalid
		}
	}
	if len(b.Move) > 0 && next.Inflight == nil {
		next.Inflight = make(map[uint16]Inflight)
	}
	for i, id := range b.Move {
		if id == 0 || (!legacy && acked[id]) || next.LastSequence == ^uint64(0) {
			return nil, ErrInvalid
		}
		if _, exists := next.Inflight[id]; exists {
			return nil, ErrInvalid
		}
		next.LastSequence++
		next.Inflight[id] = Inflight{Message: state.Queue[i], Phase: Publish, Sequence: next.LastSequence}
	}
	startIDs := make([]int, 0, len(b.Start))
	for packetID := range b.Start {
		startIDs = append(startIDs, int(packetID))
	}
	sort.Ints(startIDs)
	for _, value := range startIDs {
		packetID := uint16(value)
		message := b.Start[packetID]
		message.Payload = bytes.Clone(message.Payload)
		message.Metadata = packets.CloneMetadata(message.Metadata)
		if packetID == 0 || acked[packetID] || next.LastSequence == ^uint64(0) {
			return nil, ErrInvalid
		}
		if _, exists := next.Inflight[packetID]; exists {
			return nil, ErrInvalid
		}
		if validate(id, &State{Queue: []Message{message}}) != nil {
			return nil, ErrInvalid
		}
		if next.Inflight == nil {
			next.Inflight = make(map[uint16]Inflight)
		}
		next.LastSequence++
		next.Inflight[packetID] = Inflight{Message: message, Phase: Publish, Sequence: next.LastSequence}
	}
	next.Subscriptions = state.Subscriptions
	if state.Subscriptions != nil && len(b.SetSubscriptions)+len(b.RemoveSubscriptions) != 0 {
		next.Subscriptions = make(map[string]byte, len(state.Subscriptions))
		for filter, qos := range state.Subscriptions {
			next.Subscriptions[filter] = qos
		}
	}
	if len(b.SetSubscriptions) > 0 && next.Subscriptions == nil {
		next.Subscriptions = make(map[string]byte)
	}
	for _, filter := range b.RemoveSubscriptions {
		delete(next.Subscriptions, filter)
	}
	for filter, qos := range b.SetSubscriptions {
		next.Subscriptions[filter] = qos
	}
	next.Queue = state.Queue[b.Remove+len(b.Move):]
	if len(b.Enqueue) != 0 {
		next.Queue = append(next.Queue[:len(next.Queue):len(next.Queue)], clone(&State{Queue: b.Enqueue}).Queue...)
	}
	return next, nil
}

func clone(s *State) *State {
	if s == nil {
		return nil
	}
	c := &State{LastSequence: s.LastSequence, Epoch: s.Epoch, Transient: s.Transient}
	if s.Inbound != nil {
		c.Inbound = make(map[uint16]Message, len(s.Inbound))
		for id, message := range s.Inbound {
			c.Inbound[id] = copyMessage(message)
		}
	}
	if s.Subscriptions != nil {
		c.Subscriptions = make(map[string]byte, len(s.Subscriptions))
		for k, v := range s.Subscriptions {
			c.Subscriptions[k] = v
		}
	}
	if s.Queue != nil {
		c.Queue = make([]Message, len(s.Queue))
		for i, m := range s.Queue {
			c.Queue[i] = m
			c.Queue[i].Payload = bytes.Clone(m.Payload)
			c.Queue[i].Metadata = packets.CloneMetadata(m.Metadata)
		}
	}
	if s.Inflight != nil {
		c.Inflight = make(map[uint16]Inflight, len(s.Inflight))
		for id, item := range s.Inflight {
			item.Message.Payload = bytes.Clone(item.Message.Payload)
			item.Message.Metadata = packets.CloneMetadata(item.Message.Metadata)
			c.Inflight[id] = item
		}
	}
	return c
}

func copyMessage(m Message) Message {
	m.Payload = bytes.Clone(m.Payload)
	m.Metadata = packets.CloneMetadata(m.Metadata)
	return m
}

func matchFilter(filter, topic string) bool {
	if strings.HasPrefix(filter, "$share/") || (strings.HasPrefix(topic, "$") && !strings.HasPrefix(filter, "$")) {
		return false
	}
	for {
		f, frest, fmore := strings.Cut(filter, "/")
		t, trest, tmore := strings.Cut(topic, "/")
		if f == "#" {
			return !fmore
		}
		if f != "+" && f != t {
			return false
		}
		if !tmore {
			return !fmore || frest == "#"
		}
		if !fmore {
			return false
		}
		filter, topic = frest, trest
	}
}

// applyRelease removes the publisher's pending packet and enqueues subscriber
// deliveries from one record. Replay evaluates it against the same session state.
func (s *Store) applyRelease(id string, packetID uint16, version uint64, skipDelivery bool, at time.Time) {
	source := s.entries[id].state
	message := source.Inbound[packetID]
	message.QueuedAt = at
	s.applyFanout(id, packetID, message, version, skipDelivery)
}

func matchingQoS(state *State, message Message) (qos byte) {
	for filter, q := range state.Subscriptions {
		if q > qos && matchFilter(filter, message.Topic) {
			qos = min(q, message.QoS)
		}
	}
	return qos
}

func (s *Store) checkFanout(limits Limits, id string, message Message) error {
	if !limits.Enabled() {
		return nil
	}
	deliveryBytes := messageBytes(message)
	for target, e := range s.entries {
		if e.state == nil || target == id || matchingQoS(e.state, message) == 0 {
			continue
		}
		before := e.pending
		after := before
		after.Messages++
		after.Bytes += deliveryBytes
		if !limits.admits(before, after) {
			return ErrQuota
		}
	}
	return nil
}

// Fanout admits all matching durable deliveries atomically or none of them.
func (s *Store) Fanout(message Message, limits Limits) error {
	if message.QoS == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return storage.ErrClosed
	}
	if s.failed != nil {
		return s.failed
	}
	if validate("fanout", &State{Queue: []Message{message}}) != nil || s.sequence == ^uint64(0) {
		return ErrInvalid
	}
	if err := s.checkFanout(limits, "", message); err != nil {
		return err
	}
	version := s.sequence + 1
	if s.log != nil {
		matched := false
		for _, e := range s.entries {
			if e.state != nil && matchingQoS(e.state, message) != 0 {
				matched = true
				break
			}
		}
		if !matched {
			return nil
		}
		data, err := json.Marshal(record{Format: 6, Sequence: version, Publication: &message})
		if err != nil {
			return err
		}
		if len(data) > storage.MaxRecordSize {
			return storage.ErrTooLarge
		}
		if err := s.append(data); err != nil {
			s.failed = err
			return err
		}
	}
	s.applyFanout("", 0, copyMessage(message), version, false)
	return nil
}

func (s *Store) applyFanout(id string, packetID uint16, message Message, version uint64, skipDelivery bool) {
	deliveryBytes := messageBytes(message)
	for target, e := range s.entries {
		if e.state == nil {
			continue
		}
		next := *e.state
		if target == id {
			delete(next.Inbound, packetID)
			e.pending.Messages--
			e.pending.Bytes -= deliveryBytes
		}
		var qos byte
		if !skipDelivery {
			qos = matchingQoS(&next, message)
		}
		if qos > 0 {
			delivery := message
			delivery.QoS, delivery.Retain = qos, false
			next.Queue = append(next.Queue, delivery)
			e.pending.Messages++
			e.pending.Bytes += deliveryBytes
		}
		if target == id || qos > 0 {
			s.install(target, entry{version, &next, e.pending}, usageChange{in: deltaUsage(packetID != 0 && target == id, -1, -deliveryBytes), q: deltaUsage(qos > 0, 1, deliveryBytes)}, false, queuedTimes(deliveryIf(qos > 0, message)))
			if qos > 0 {
				s.notify(target)
			}
		}
	}
	s.sequence = version
}

// messageReadBytes preserves payload-only budgets for legacy messages while
// charging MQTT5 metadata, including its properties, at its JSON-encoded size.
func messageReadBytes(m Message, remaining int) (int, error) {
	if len(m.Payload) > remaining {
		return 0, storage.ErrTooLarge
	}
	size := len(m.Payload)
	if m.Metadata != nil {
		data, err := json.Marshal(m.Metadata)
		if err != nil {
			return 0, err
		}
		if len(data) > remaining-size {
			return 0, storage.ErrTooLarge
		}
		size += len(data)
	}
	return size, nil
}

// ReadQueue returns at most limit messages starting at offset, with at most
// maxBytes of payload plus JSON-encoded metadata. An oversized first message yields ErrTooLarge so callers
// can increase the bound. The version identifies the snapshot for CAS and
// subsequent pages; restart pagination if the version changes.
func (s *Store) ReadQueue(id string, offset, limit, maxBytes int) ([]Message, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, 0, storage.ErrClosed
	}
	if s.failed != nil {
		return nil, 0, s.failed
	}
	if id == "" || !utf8.ValidString(id) || offset < 0 || limit <= 0 || maxBytes <= 0 {
		return nil, 0, ErrInvalid
	}
	e := s.entries[id]
	if e.state == nil {
		return nil, e.version, nil
	}
	if offset > len(e.state.Queue) {
		return nil, e.version, ErrInvalid
	}
	var result []Message
	used := 0
	for _, m := range e.state.Queue[offset:] {
		if len(result) == limit {
			break
		}
		size, err := messageReadBytes(m, maxBytes-used)
		if err != nil {
			if !errors.Is(err, storage.ErrTooLarge) {
				return nil, e.version, err
			}
			if len(result) == 0 {
				return nil, e.version, storage.ErrTooLarge
			}
			break
		}
		m.Payload = bytes.Clone(m.Payload)
		m.Metadata = packets.CloneMetadata(m.Metadata)
		result = append(result, m)
		used += size
	}
	return result, e.version, nil
}

type InflightEntry struct {
	PacketID uint16
	Inflight Inflight
}

// ReadInflight returns entries in send order strictly after afterSequence.
// maxBytes counts payload plus JSON-encoded metadata, as in ReadQueue.
// As with ReadQueue, callers must compare versions across pages.
func (s *Store) ReadInflight(id string, afterSequence uint64, limit, maxBytes int) ([]InflightEntry, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, 0, storage.ErrClosed
	}
	if s.failed != nil {
		return nil, 0, s.failed
	}
	if id == "" || !utf8.ValidString(id) || limit <= 0 || maxBytes <= 0 {
		return nil, 0, ErrInvalid
	}
	e := s.entries[id]
	if e.state == nil {
		return nil, e.version, nil
	}
	items := make([]InflightEntry, 0, len(e.state.Inflight))
	for packetID, item := range e.state.Inflight {
		if item.Sequence > afterSequence {
			items = append(items, InflightEntry{PacketID: packetID, Inflight: item})
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Inflight.Sequence < items[j].Inflight.Sequence })
	var result []InflightEntry
	used := 0
	for _, entry := range items {
		if len(result) == limit {
			break
		}
		item := entry.Inflight
		size, err := messageReadBytes(item.Message, maxBytes-used)
		if err != nil {
			if !errors.Is(err, storage.ErrTooLarge) {
				return nil, e.version, err
			}
			if len(result) == 0 {
				return nil, e.version, storage.ErrTooLarge
			}
			break
		}
		item.Message.Payload = bytes.Clone(item.Message.Payload)
		item.Message.Metadata = packets.CloneMetadata(item.Message.Metadata)
		used += size
		result = append(result, InflightEntry{PacketID: entry.PacketID, Inflight: item})
	}
	return result, e.version, nil
}

// insertPage keeps only the lexicographically first limit candidates.
func insertPage(page []string, value string, limit int) []string {
	i := sort.SearchStrings(page, value)
	if i >= limit {
		return page
	}
	page = append(page, "")
	copy(page[i+1:], page[i:])
	page[i] = value
	if len(page) > limit {
		page = page[:limit]
	}
	return page
}

// List returns live client IDs strictly after afterID. The returned global
// sequence must match across pages; any successful write invalidates a scan.
// maxBytes bounds the sum of returned UTF-8 ID bytes.
func (s *Store) List(afterID string, limit, maxBytes int) ([]string, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, 0, storage.ErrClosed
	}
	if s.failed != nil {
		return nil, 0, s.failed
	}
	if !utf8.ValidString(afterID) || limit <= 0 || maxBytes <= 0 {
		return nil, 0, ErrInvalid
	}
	var page []string
	for id, e := range s.entries {
		if e.state != nil && id > afterID {
			page = insertPage(page, id, limit)
		}
	}
	used := 0
	for i, id := range page {
		if len(id) > maxBytes-used {
			if i == 0 {
				return nil, s.sequence, storage.ErrTooLarge
			}
			return page[:i], s.sequence, nil
		}
		used += len(id)
	}
	return page, s.sequence, nil
}

type Subscription struct {
	Filter string
	QoS    byte
}

// ReadSubscriptions returns filters strictly after afterFilter in lexical
// order, bounded by count and total filter bytes. Compare versions across pages.
func (s *Store) ReadSubscriptions(id, afterFilter string, limit, maxBytes int) ([]Subscription, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, 0, storage.ErrClosed
	}
	if s.failed != nil {
		return nil, 0, s.failed
	}
	if id == "" || !utf8.ValidString(id) || !utf8.ValidString(afterFilter) || limit <= 0 || maxBytes <= 0 {
		return nil, 0, ErrInvalid
	}
	e := s.entries[id]
	if e.state == nil {
		return nil, e.version, nil
	}
	var filters []string
	for filter := range e.state.Subscriptions {
		if filter > afterFilter {
			filters = insertPage(filters, filter, limit)
		}
	}
	var result []Subscription
	used := 0
	for _, filter := range filters {
		if len(filter) > maxBytes-used {
			if len(result) == 0 {
				return nil, e.version, storage.ErrTooLarge
			}
			break
		}
		result = append(result, Subscription{Filter: filter, QoS: e.state.Subscriptions[filter]})
		used += len(filter)
	}
	return result, e.version, nil
}

// Open replays the entire log and fails closed on malformed records.
func Open(path string) (*Store, error) {
	return OpenLimited(path, Limits{})
}

func OpenLimited(path string, limits Limits) (*Store, error) {
	if !limits.Valid() {
		return nil, ErrInvalid
	}
	l, err := storage.Open(path)
	if err != nil {
		return nil, err
	}
	s := &Store{log: l, limits: limits, entries: make(map[string]entry)}
	err = l.Replay(func(data []byte) error {
		if !utf8.Valid(data) || !validSurrogates(data) {
			return ErrCorrupt
		}
		var r record
		d := json.NewDecoder(bytes.NewReader(data))
		d.DisallowUnknownFields()
		if err := d.Decode(&r); err != nil {
			return fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		if err := d.Decode(new(any)); err != io.EOF {
			return ErrCorrupt
		}
		if r.Sequence == 0 || r.Sequence != s.sequence+1 {
			return ErrCorrupt
		}
		if r.Format == 7 {
			if r.At.IsZero() || r.Publication != nil || r.ClientID != "" || r.Batch != nil || r.State != nil || r.Release != 0 || r.SkipDelivery || len(r.ExpireIDs) == 0 || len(r.ExpireIDs) > expireSessionsPerBatch {
				return ErrCorrupt
			}
			for _, id := range r.ExpireIDs {
				if !s.expireSession(id, r.At, r.Sequence) {
					return ErrCorrupt
				}
			}
			s.sequence = r.Sequence
			return nil
		}
		if len(r.ExpireIDs) != 0 {
			return ErrCorrupt
		}
		if r.Format == 6 {
			if r.Publication == nil || r.ClientID != "" || r.Batch != nil || r.State != nil || r.Release != 0 || r.SkipDelivery || !r.At.IsZero() ||
				validate("fanout", &State{Queue: []Message{*r.Publication}}) != nil {
				return ErrCorrupt
			}
			s.applyFanout("", 0, *r.Publication, r.Sequence, false)
			return nil
		}
		if r.Publication != nil || r.ClientID == "" || !utf8.ValidString(r.ClientID) || (r.Format != 5 && !r.At.IsZero()) {
			return ErrCorrupt
		}
		if r.Format == 5 {
			e := s.entries[r.ClientID]
			if r.State != nil || r.Batch != nil || e.state == nil || r.Release == 0 {
				return ErrCorrupt
			}
			if _, ok := e.state.Inbound[r.Release]; !ok {
				return ErrCorrupt
			}
			s.applyRelease(r.ClientID, r.Release, r.Sequence, r.SkipDelivery, r.At)
			return nil
		}
		if r.Release != 0 || r.SkipDelivery {
			return ErrCorrupt
		}
		if r.Format == 1 || r.Format == 3 {
			if r.Batch != nil {
				return ErrCorrupt
			}
			if r.Format == 1 && r.State != nil {
				// Legacy snapshots did not record an order. More than one
				// inflight message cannot be recovered without guessing.
				if r.State.LastSequence != 0 || len(r.State.Inflight) > 1 {
					return ErrCorrupt
				}
				for id, item := range r.State.Inflight {
					if item.Sequence != 0 {
						return ErrCorrupt
					}
					item.Sequence = 1
					r.State.LastSequence = 1
					r.State.Inflight[id] = item
				}
			}
			if validate(r.ClientID, r.State) != nil {
				return ErrCorrupt
			}
		} else if r.Format == 2 || r.Format == 4 {
			if r.State != nil {
				return ErrCorrupt
			}
			var err error
			r.State, err = applyBatch(r.ClientID, s.entries[r.ClientID].state, r.Batch, r.Format == 2)
			if err != nil {
				return ErrCorrupt
			}
		} else {
			return ErrCorrupt
		}
		s.sequence = r.Sequence
		if r.Batch == nil {
			s.install(r.ClientID, entry{r.Sequence, r.State, Usage{}}, usageChange{}, true, queueTimes{})
		} else {
			old := s.entries[r.ClientID]
			removed := old.state.Queue[:r.Batch.Remove+len(r.Batch.Move)]
			change := batchUsage(old.state, r.State, r.Batch)
			old.pending.merge(change.total(), 1)
			s.install(r.ClientID, entry{r.Sequence, r.State, old.pending}, change, false, batchTimes(removed, r.Batch.Enqueue))
			clear(removed)
		}
		return nil
	})
	if err != nil {
		_ = l.Close()
		return nil, err
	}
	return s, nil
}

// Get returns an independent snapshot and its version. A missing or deleted
// session has nil state; its version is retained and must be used for Put.
func (s *Store) Get(id string) (*State, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, 0, storage.ErrClosed
	}
	if s.failed != nil {
		return nil, 0, s.failed
	}
	if id == "" || !utf8.ValidString(id) {
		return nil, 0, ErrInvalid
	}
	e := s.entries[id]
	return clone(e.state), e.version, nil
}

func (s *Store) Epoch(id string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, storage.ErrClosed
	}
	if s.failed != nil {
		return 0, s.failed
	}
	if e := s.entries[id]; e.state != nil {
		return e.state.Epoch, nil
	}
	return 0, nil
}

// Inspect returns CAS metadata and one inflight entry without copying the backlog.
func (s *Store) Inspect(id string, packetID uint16) (uint64, bool, Inflight, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, false, Inflight{}, false, storage.ErrClosed
	}
	if s.failed != nil {
		return 0, false, Inflight{}, false, s.failed
	}
	e := s.entries[id]
	if e.state == nil {
		return e.version, false, Inflight{}, false, nil
	}
	item, ok := e.state.Inflight[packetID]
	item.Message.Payload = bytes.Clone(item.Message.Payload)
	item.Message.Metadata = packets.CloneMetadata(item.Message.Metadata)
	return e.version, true, item, ok, nil
}

// Put atomically replaces one session if expected matches its current version.
// A nil state deletes it. On an append error the outcome is uncertain; close
// and reopen before retrying. Callers must not mutate state concurrently with Put.
func (s *Store) Put(id string, expected uint64, state *State) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, storage.ErrClosed
	}
	if s.failed != nil {
		return 0, s.failed
	}
	if err := validate(id, state); err != nil {
		return 0, err
	}
	if s.entries[id].version != expected {
		return 0, ErrConflict
	}
	if state != nil && s.entries[id].state != nil && state.LastSequence < s.entries[id].state.LastSequence {
		return 0, ErrInvalid
	}
	if s.sequence == ^uint64(0) {
		return 0, ErrInvalid
	}
	r := record{Format: 3, Sequence: s.sequence + 1, ClientID: id, State: clone(state)}
	data, err := json.Marshal(r)
	if err != nil {
		return 0, err
	}
	if len(data) > storage.MaxRecordSize {
		return 0, storage.ErrTooLarge
	}
	if err = s.append(data); err != nil {
		s.failed = err
		return 0, err
	}
	s.sequence = r.Sequence
	s.install(id, entry{r.Sequence, r.State, Usage{}}, usageChange{}, true, queueTimes{})
	s.notify(id)
	return r.Sequence, nil
}

// Apply commits a batch to an existing session using the same CAS version as Put.
// The total backlog can exceed MaxRecordSize; each individual batch cannot.
// Input must not be mutated concurrently. Failed appends require reopening.
func (s *Store) Apply(id string, expected uint64, batch Batch) (uint64, error) {
	return s.ApplyLimited(id, expected, batch, s.limits)
}

func (s *Store) ApplyLimited(id string, expected uint64, batch Batch, limits Limits) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.apply(id, expected, batch, limits)
}

// ApplyOwned serializes non-positional mutations against the active owner,
// independently of concurrent appends to its queue.
func (s *Store) ApplyOwned(id string, batch Batch) (uint64, error) {
	return s.ApplyOwnedLimited(id, batch, s.limits)
}

func (s *Store) ApplyOwnedLimited(id string, batch Batch, limits Limits) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if batch.ExpectedEpoch == nil || batch.Remove != 0 || len(batch.Move) != 0 || s.entries[id].state == nil {
		return 0, ErrConflict
	}
	return s.apply(id, s.entries[id].version, batch, limits)
}

func (s *Store) apply(id string, expected uint64, batch Batch, limits Limits) (uint64, error) {
	if s.closed {
		return 0, storage.ErrClosed
	}
	if s.failed != nil {
		return 0, s.failed
	}
	if id == "" || !utf8.ValidString(id) {
		return 0, ErrInvalid
	}
	if s.entries[id].version != expected {
		return 0, ErrConflict
	}
	if s.sequence == ^uint64(0) {
		return 0, ErrInvalid
	}
	next, err := applyBatch(id, s.entries[id].state, &batch, false)
	if err != nil {
		return 0, err
	}
	prev := s.entries[id]
	change := batchUsage(prev.state, next, &batch)
	usage := prev.pending
	usage.merge(change.total(), 1)
	if !limits.admits(prev.pending, usage) {
		return 0, ErrQuota
	}
	r := record{Format: 4, Sequence: s.sequence + 1, ClientID: id, Batch: &batch}
	data, err := json.Marshal(r)
	if err != nil {
		return 0, err
	}
	if len(data) > storage.MaxRecordSize {
		return 0, storage.ErrTooLarge
	}
	if err = s.append(data); err != nil {
		s.failed = err
		return 0, err
	}
	s.sequence = r.Sequence
	removed := batch.Remove + len(batch.Move)
	s.install(id, entry{r.Sequence, next, usage}, change, false, batchTimes(prev.state.Queue[:removed], batch.Enqueue))
	clear(prev.state.Queue[:removed])
	if len(batch.Enqueue) != 0 || batch.NextEpoch != nil {
		s.notify(id)
	}
	return r.Sequence, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return storage.ErrClosed
	}
	s.closed = true
	if s.log == nil {
		return nil
	}
	return s.log.Close()
}

// Receive records the first PUBLISH for this ID before PUBREC. Retries do not
// replace the original payload, even if the client sends a different payload.
func (s *Store) Receive(id string, epoch uint64, packetID uint16, message Message, maximum int) error {
	return s.ReceiveLimited(id, epoch, packetID, message, maximum, s.limits)
}

func (s *Store) ReceiveLimited(id string, epoch uint64, packetID uint16, message Message, maximum int, limits Limits) error {
	if packetID == 0 {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return storage.ErrClosed
	}
	if s.failed != nil {
		return s.failed
	}
	e := s.entries[id]
	state := e.state
	if state == nil || state.Epoch != epoch {
		return ErrConflict
	}
	if _, ok := state.Inbound[packetID]; ok {
		return nil
	}
	if maximum > 0 && len(state.Inbound) >= maximum {
		return ErrInvalid
	}
	if err := s.checkFanout(limits, id, message); err != nil {
		return err
	}
	_, err := s.apply(id, e.version, Batch{ExpectedEpoch: &epoch, Receive: map[uint16]Message{packetID: message}}, limits)
	return err
}

// Release commits the transition and durable fanout before PUBCOMP.
func (s *Store) Release(id string, epoch uint64, packetID uint16, now time.Time) (Message, bool, error) {
	return s.ReleaseLimited(id, epoch, packetID, now, s.limits)
}

func (s *Store) ReleaseLimited(id string, epoch uint64, packetID uint16, now time.Time, limits Limits) (Message, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Message{}, false, storage.ErrClosed
	}
	if s.failed != nil {
		return Message{}, false, s.failed
	}
	e := s.entries[id]
	if e.state == nil || e.state.Epoch != epoch {
		return Message{}, false, ErrConflict
	}
	message, found := e.state.Inbound[packetID]
	if !found {
		return Message{}, false, nil
	}
	expired := message.Metadata != nil && !message.Metadata.ExpiresAt.IsZero() && !now.Before(message.Metadata.ExpiresAt)
	if !expired {
		if err := s.checkFanout(limits, id, message); err != nil {
			return Message{}, false, err
		}
	}
	r := record{Format: 5, Sequence: s.sequence + 1, ClientID: id, Release: packetID, SkipDelivery: expired, At: now.UTC()}
	if r.Sequence == 0 {
		return Message{}, false, ErrInvalid
	}
	data, err := json.Marshal(r)
	if err != nil {
		return Message{}, false, err
	}
	if err = s.append(data); err != nil {
		s.failed = err
		return Message{}, false, err
	}
	s.applyRelease(id, packetID, r.Sequence, expired, r.At)
	if expired {
		return Message{}, true, nil
	}
	return copyMessage(message), true, nil
}
