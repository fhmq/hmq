package sessionstore

import (
	"errors"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/fhmq/hmq/v4/broker/packets"
)

func TestOwnedUpdatesAndAtomicFIFO(t *testing.T) {
	s := NewReplica()
	epoch, _, err := s.Claim("sub", false, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ApplyOwned("sub", Batch{ExpectedEpoch: &epoch, SetSubscriptions: map[string]byte{"topic": 1}}); err != nil {
		t.Fatal(err)
	}
	for _, payload := range []string{"first", "second"} {
		if err := s.Fanout(Message{Topic: "topic", QoS: 1, Payload: []byte(payload)}, Limits{}); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range []string{"first", "second", "concurrent"} {
		m, moved, err := s.MoveHead("sub", epoch, 1, time.Now())
		if err != nil || !moved || string(m.Payload) != want {
			t.Fatalf("FIFO head: %q, moved=%v, %v", m.Payload, moved, err)
		}
		if i == 0 {
			if err := s.Fanout(Message{Topic: "topic", QoS: 1, Payload: []byte("concurrent")}, Limits{}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := s.ApplyOwned("sub", Batch{ExpectedEpoch: &epoch, Acks: []Ack{{1, "PUBACK"}}}); err != nil {
			t.Fatal(err)
		}
	}
	if c := s.Capacity(); c.Queued.Messages+c.Outbound.Messages != 0 {
		t.Fatalf("unexpected pending deliveries: %+v", c)
	}
	if err := s.Forget("sub", epoch); err != nil {
		t.Fatal(err)
	}
	next, present, err := s.Claim("sub", false, false)
	if err != nil || present || next <= epoch {
		t.Fatalf("recreated session: epoch=%d present=%v err=%v", next, present, err)
	}
	if _, err = s.ApplyOwned("sub", Batch{ExpectedEpoch: &epoch}); !errors.Is(err, ErrConflict) {
		t.Fatalf("accepted stale owner: %v", err)
	}
}

func BenchmarkCapacity(b *testing.B) {
	for _, n := range []int{1, 100000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			s := NewReplica()
			q := make([]Message, n)
			for i := range q {
				q[i] = Message{Topic: "topic", QoS: 1, QueuedAt: time.Unix(int64(i), 0)}
			}
			if _, err := s.Put("sub", 0, &State{Epoch: 1, Queue: q}); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				_ = s.Capacity()
			}
		})
	}
}

func TestExpireOfflineQueueReclaimsQuotaAndReplays(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.wal")
	limits := Limits{MaxPendingMessages: 3}
	s, err := OpenLimited(path, limits)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	next := Message{Topic: "topic", QoS: 1, QueuedAt: now}
	expired := next
	expired.QueuedAt = now.Add(-2 * time.Second)
	expired.Metadata = &packets.PublishMetadata{ExpiresAt: now.Add(-time.Second)}
	if _, err := s.Put("offline", 0, &State{Epoch: 1, Queue: []Message{next, expired}, Subscriptions: map[string]byte{"topic": 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Receive("offline", 1, 2, Message{Topic: "topic", QoS: 2, Metadata: expired.Metadata}, 4); err != nil {
		t.Fatal(err)
	}
	if err := s.Fanout(next, limits); !errors.Is(err, ErrQuota) {
		t.Fatalf("expected quota before cleanup: %v", err)
	}
	if err := s.ExpireQueued(now); err != nil {
		t.Fatal(err)
	}
	if err := s.Fanout(next, limits); err != nil {
		t.Fatalf("expired offline item still charges quota: %v", err)
	}
	want := s.Capacity()
	if want.Queued.Messages != 2 || want.InboundQoS2.Messages != 1 || want.OldestQueuedAt == nil || !want.OldestQueuedAt.Equal(now) {
		t.Fatalf("incorrect capacity: %+v", want)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = OpenLimited(path, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got := s.Capacity(); !reflect.DeepEqual(got, want) {
		t.Fatalf("capacity after replay: %+v, want %+v", got, want)
	}
}

func TestExpiryHoldDoesNotChangeWALReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.wal")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	m := Message{Topic: "topic", QoS: 1, Metadata: &packets.PublishMetadata{ExpiresAt: now}}
	for _, id := range []string{"held", "offline"} {
		if _, err := s.Put(id, 0, &State{Queue: []Message{m}}); err != nil {
			t.Fatal(err)
		}
	}
	release := s.HoldExpiry("held")
	if err := s.ExpireQueued(now); err != nil {
		t.Fatal(err)
	}
	release()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for id, want := range map[string]int{"held": 1, "offline": 0} {
		st, _, err := s.Get(id)
		if err != nil || st == nil || len(st.Queue) != want {
			t.Fatalf("%s: replayed %#v, %v", id, st, err)
		}
	}
}

func TestLegacySessionCollectionAndCleanChurn(t *testing.T) {
	s := NewReplica()
	if _, err := s.Put("legacy-tombstone", 0, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put("legacy-clean", 0, &State{Epoch: 2, Transient: true}); err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		if _, _, err := s.Claim(string(rune(i+32)), true, false); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.entries) != 2 || !s.HasLegacySessions() {
		t.Fatal("clean connections left replicated state")
	}
	if err := s.CollectLegacySessions(); err != nil {
		t.Fatal(err)
	}
	data, err := s.Checkpoint()
	if err != nil {
		t.Fatal(err)
	}
	recovered := NewReplica()
	if err := recovered.RestoreCheckpoint(data); err != nil {
		t.Fatal(err)
	}
	if len(recovered.entries) != 0 || recovered.HasLegacySessions() {
		t.Fatal("collected metadata recovered")
	}
	if epoch, _, err := recovered.Claim("legacy-clean", false, false); err != nil || epoch <= 2 {
		t.Fatalf("epoch reuse after checkpoint: %d %v", epoch, err)
	}
}
