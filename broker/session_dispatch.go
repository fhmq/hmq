package broker

import (
	"hash/maphash"
	"sync"
	"time"

	"github.com/fhmq/hmq/v4/broker/sessionstore"
	"go.uber.org/zap"
)

const sessionDispatchShards = 8
const sessionDispatchBuffer = 1024

type sessionDispatcher struct {
	seed   maphash.Seed
	shards [sessionDispatchShards]sessionDispatchShard
}

type sessionDispatchShard struct {
	mu      sync.Mutex
	pending map[string]struct{}
	ready   chan string
}

func (b *Broker) scheduleSession(id string) {
	d := b.sessionDispatch
	if d == nil {
		return
	}
	value, ok := b.clients.Load(id)
	if !ok || value.(*client).durableEpoch == 0 {
		return
	}
	shard := &d.shards[maphash.String(d.seed, id)%sessionDispatchShards]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if _, ok := shard.pending[id]; ok {
		return
	}
	select {
	case shard.ready <- id:
		shard.pending[id] = struct{}{}
	default:
		// The sweep retries signals dropped under sustained dispatch load.
	}
}

func (b *Broker) startSessionDispatcher(store *sessionstore.Store, quorum bool) {
	d := &sessionDispatcher{seed: maphash.MakeSeed()}
	for i := range d.shards {
		s := &d.shards[i]
		s.pending = make(map[string]struct{})
		s.ready = make(chan string, sessionDispatchBuffer)
	}
	b.sessionDispatch = d
	store.SetChangeHook(b.scheduleSession)
	for i := range d.shards {
		s := &d.shards[i]
		b.launch(func() {
			for b.ctx.Err() == nil {
				select {
				case <-b.ctx.Done():
					return
				case id := <-s.ready:
					s.mu.Lock()
					delete(s.pending, id)
					s.mu.Unlock()
					b.dispatchSession(store, id)
				}
			}
		})
	}
	b.launch(func() {
		sweep := time.NewTicker(2 * time.Second)
		defer sweep.Stop()
		for {
			select {
			case <-b.ctx.Done():
				return
			case now := <-sweep.C:
				if !quorum && store.HasExpired(now) {
					if err := store.ExpireQueued(now.UTC()); err != nil {
						log.Warn("expire durable queue", zap.Error(err))
					}
				}
				b.clients.Range(func(_, value any) bool {
					c := value.(*client)
					if c.durable() {
						epoch, pending := store.QueueOwner(c.info.clientID)
						if pending || quorum && epoch != c.durableEpoch {
							b.scheduleSession(c.info.clientID)
						}
					}
					return true
				})
			}
		}
	})
}

func (b *Broker) dispatchSession(store *sessionstore.Store, id string) {
	unlock := b.lockClientConnect(id)
	value, ok := b.clients.Load(id)
	if !ok {
		unlock()
		return
	}
	c := value.(*client)
	if !c.durable() {
		unlock()
		return
	}
	epoch, pending := store.QueueOwner(id)
	disconnected := b.quorumEnabled() && epoch != c.durableEpoch || pending && c.pumpSessionQueue() != nil
	unlock()
	if disconnected {
		c.Close()
	}
}
