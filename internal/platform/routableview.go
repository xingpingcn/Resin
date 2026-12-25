// Package platform provides Platform types and the sharded routable view.
package platform

import (
	"math/rand/v2"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/Resinat/Resin/internal/node"
)

const numShards = 64

// ReadOnlyView exposes only the read operations of RoutableView.
// This is the interface vended to external callers (data plane, API)
// so they cannot bypass FullRebuild/NotifyDirty to mutate the set.
type ReadOnlyView interface {
	Contains(h node.Hash) bool
	Size() int
	RandomPick(rng *rand.Rand) (node.Hash, bool)
	Range(fn func(node.Hash) bool)
}

// RoutableView is a 64-shard concurrent set supporting O(1) random pick,
// O(1) add, O(1) remove, and O(1) contains.
type RoutableView struct {
	shards [numShards]shard
	size   atomic.Int64 // total count across all shards

	groupMu   sync.RWMutex
	groups    []egressGroup
	groupByIP map[netip.Addr]int
	members   map[node.Hash]membership
}

type membership struct {
	ip  netip.Addr
	pos int // position in the group's dense node slice
}

type egressGroup struct {
	ip    netip.Addr
	nodes []node.Hash
}

// EgressIPView is implemented by routable node views, not relay views.
type EgressIPView interface {
	ReadOnlyView
	ContainsEgress(h node.Hash, ip netip.Addr) bool
	EgressGroup(ip netip.Addr) []node.Hash
	EgressIPCount() int
	RandomPickEgressGroup(rng *rand.Rand) (netip.Addr, []node.Hash, bool)
	RandomPickOtherEgressGroup(rng *rand.Rand, exclude netip.Addr) (netip.Addr, []node.Hash, bool)
}

type shard struct {
	mu    sync.RWMutex
	nodes []node.Hash
	index map[node.Hash]int // hash → position in nodes slice
}

// NewRoutableView creates an empty RoutableView.
func NewRoutableView() *RoutableView {
	rv := &RoutableView{
		groupByIP: make(map[netip.Addr]int),
		members:   make(map[node.Hash]membership),
	}
	for i := range rv.shards {
		rv.shards[i].index = make(map[node.Hash]int)
	}
	return rv
}

// shardFor returns the shard index for a given hash.
func shardFor(h node.Hash) int {
	// Use first byte for shard selection.
	return int(h[0]) % numShards
}

// Add inserts only a node hash. Platform mutations use SetEgressIP instead
// to maintain both the node set and the routable IP index.
func (rv *RoutableView) Add(h node.Hash) {
	s := &rv.shards[shardFor(h)]
	s.mu.Lock()
	defer s.mu.Unlock()
	rv.addLocked(s, h)
}

func (rv *RoutableView) addLocked(s *shard, h node.Hash) {
	if _, ok := s.index[h]; ok {
		return
	}
	s.index[h] = len(s.nodes)
	s.nodes = append(s.nodes, h)
	rv.size.Add(1)
}

// Remove deletes a hash from the view. No-op if absent.
// Uses swap-last-remove for O(1).
func (rv *RoutableView) Remove(h node.Hash) {
	s := &rv.shards[shardFor(h)]
	s.mu.Lock()
	defer s.mu.Unlock()
	idx, ok := s.index[h]
	if !ok {
		return
	}
	rv.groupMu.Lock()
	defer rv.groupMu.Unlock()
	rv.removeEgressIPLocked(h)
	last := len(s.nodes) - 1
	if idx != last {
		s.nodes[idx] = s.nodes[last]
		s.index[s.nodes[idx]] = idx
	}
	s.nodes = s.nodes[:last]
	delete(s.index, h)
	rv.size.Add(-1)
}

// SetEgressIP inserts or moves a routable node. An unknown address makes
// the node ineligible. Mutations always lock the shard before the IP index.
func (rv *RoutableView) SetEgressIP(h node.Hash, ip netip.Addr) {
	if !ip.IsValid() {
		rv.Remove(h)
		return
	}
	ip = ip.Unmap()
	s := &rv.shards[shardFor(h)]
	s.mu.Lock()
	defer s.mu.Unlock()
	rv.groupMu.Lock()
	defer rv.groupMu.Unlock()
	if old, ok := rv.members[h]; ok && old.ip == ip {
		return
	}
	rv.addLocked(s, h)
	rv.removeEgressIPLocked(h)
	idx, ok := rv.groupByIP[ip]
	if !ok {
		idx = len(rv.groups)
		rv.groups = append(rv.groups, egressGroup{ip: ip})
		rv.groupByIP[ip] = idx
	}
	g := &rv.groups[idx]
	rv.members[h] = membership{ip: ip, pos: len(g.nodes)}
	g.nodes = append(g.nodes, h)
}

// Both removals are swap-last; no scan even for large groups.
func (rv *RoutableView) removeEgressIPLocked(h node.Hash) {
	m, ok := rv.members[h]
	if !ok {
		return
	}
	delete(rv.members, h)
	idx := rv.groupByIP[m.ip]
	g := &rv.groups[idx]
	last := len(g.nodes) - 1
	if m.pos != last {
		moved := g.nodes[last]
		g.nodes[m.pos] = moved
		rv.members[moved] = m
	}
	g.nodes = g.nodes[:last]
	if last != 0 {
		return
	}
	delete(rv.groupByIP, m.ip)
	end := len(rv.groups) - 1
	if idx != end {
		rv.groups[idx] = rv.groups[end]
		rv.groupByIP[rv.groups[idx].ip] = idx
	}
	rv.groups[end] = egressGroup{}
	rv.groups = rv.groups[:end]
}

// ContainsEgress verifies the current platform membership after a live pick.
func (rv *RoutableView) ContainsEgress(h node.Hash, ip netip.Addr) bool {
	rv.groupMu.RLock()
	defer rv.groupMu.RUnlock()
	m, ok := rv.members[h]
	return ok && m.ip == ip.Unmap()
}

// EgressGroup snapshots one group without holding a lock during pool lookups.
func (rv *RoutableView) EgressGroup(ip netip.Addr) []node.Hash {
	rv.groupMu.RLock()
	defer rv.groupMu.RUnlock()
	if idx, ok := rv.groupByIP[ip.Unmap()]; ok {
		return slices.Clone(rv.groups[idx].nodes)
	}
	return nil
}

// EgressIPCount returns the number of unique routable egress addresses.
func (rv *RoutableView) EgressIPCount() int {
	rv.groupMu.RLock()
	defer rv.groupMu.RUnlock()
	return len(rv.groups)
}

// RandomPickEgressGroup selects an IP uniformly and returns a copy of its
// currently routable node hashes for per-target primary-path selection.
func (rv *RoutableView) RandomPickEgressGroup(rng *rand.Rand) (netip.Addr, []node.Hash, bool) {
	return rv.RandomPickOtherEgressGroup(rng, netip.Addr{})
}

// RandomPickOtherEgressGroup draws uniformly without replacement for P2C.
// Skip the first draw's index rather than repeatedly sampling a large group.
func (rv *RoutableView) RandomPickOtherEgressGroup(rng *rand.Rand, exclude netip.Addr) (netip.Addr, []node.Hash, bool) {
	rv.groupMu.RLock()
	defer rv.groupMu.RUnlock()
	n := len(rv.groups)
	excluded, skip := rv.groupByIP[exclude.Unmap()]
	if skip {
		n--
	}
	if n == 0 {
		return netip.Addr{}, nil, false
	}
	idx := rng.IntN(n)
	if skip && idx >= excluded {
		idx++
	}
	g := rv.groups[idx]
	return g.ip, slices.Clone(g.nodes), true
}

// Contains returns true if the hash is in the view.
func (rv *RoutableView) Contains(h node.Hash) bool {
	s := &rv.shards[shardFor(h)]
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.index[h]
	return ok
}

// Size returns the total number of hashes across all shards.
func (rv *RoutableView) Size() int {
	return int(rv.size.Load())
}

// Clear removes all entries from all shards.
func (rv *RoutableView) Clear() {
	// Do not let an Add/Remove slip between clearing its shard and resetting
	// the count and IP index. Acquire shards in a fixed order, then groupMu.
	for i := range rv.shards {
		rv.shards[i].mu.Lock()
	}
	rv.groupMu.Lock()
	for i := range rv.shards {
		s := &rv.shards[i]
		s.nodes = s.nodes[:0]
		clear(s.index)
	}
	rv.size.Store(0)
	rv.groups = nil
	clear(rv.groupByIP)
	clear(rv.members)
	rv.groupMu.Unlock()
	for i := range rv.shards {
		rv.shards[i].mu.Unlock()
	}
}

// RandomPick selects a random hash from the view.
// Returns ok=false if the view is empty.
func (rv *RoutableView) RandomPick(rng *rand.Rand) (node.Hash, bool) {
	total := rv.Size()
	if total == 0 {
		return node.Zero, false
	}

	target := rng.IntN(total)
	for i := range rv.shards {
		s := &rv.shards[i]
		s.mu.RLock()
		n := len(s.nodes)
		if target < n {
			h := s.nodes[target]
			s.mu.RUnlock()
			return h, true
		}
		target -= n
		s.mu.RUnlock()
	}
	return node.Zero, false
}

// Range calls fn for each hash in the view. If fn returns false, iteration stops.
func (rv *RoutableView) Range(fn func(node.Hash) bool) {
	for i := range rv.shards {
		s := &rv.shards[i]
		s.mu.RLock()
		for _, h := range s.nodes {
			if !fn(h) {
				s.mu.RUnlock()
				return
			}
		}
		s.mu.RUnlock()
	}
}
