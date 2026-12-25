package routing

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"net/netip"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
)

var ErrNoAvailableNodes = errors.New("no available nodes")

var randomRouteRNGPool = sync.Pool{
	New: func() any {
		return rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64()))
	},
}

// randomRoute samples distinct egress IPs, not lines. A backup increases
// redundancy without increasing the IP's probability of entering P2C.
func randomRoute(
	plat platform.RouteScope,
	stats *IPLoadStats,
	pool PoolAccessor,
	targetDomain string,
	authorities []string,
	p2cWindow time.Duration,
) (node.Hash, error) {
	view := plat.View()
	rng := randomRouteRNGPool.Get().(*rand.Rand)
	defer randomRouteRNGPool.Put(rng)
	ip1, lines1, ok := view.RandomPickEgressGroup(rng)
	if !ok {
		return node.Zero, ErrNoAvailableNodes
	}
	ip2, lines2, hasSecond := view.RandomPickOtherEgressGroup(rng, ip1)
	if !hasSecond && len(lines1) == 1 {
		// Preserve the single-node fast path. selectLiveRandomRoute performs
		// the pool lookup and retries a transient miss.
		return lines1[0], nil
	}

	now := time.Now()
	h1, ok1 := bestEgressNode(pool, ip1, lines1, targetDomain, authorities, now, p2cWindow)
	h2, ok2 := bestEgressNode(pool, ip2, lines2, targetDomain, authorities, now, p2cWindow)
	switch {
	case !ok1 && !ok2:
		return node.Zero, ErrNoAvailableNodes
	case !ok1:
		return h2, nil
	case !ok2:
		return h1, nil
	}

	lat1, lat2 := compareLatencies(h1, h2, pool, targetDomain, authorities, p2cWindow)
	if calculateScore(stats.Get(ip1), lat1, plat.Platform) < calculateScore(stats.Get(ip2), lat2, plat.Platform) {
		return h1, nil
	}
	return h2, nil
}

// bestEgressNode is shared by new routes and same-IP lease failover. Never
// compare a target observation against an unrelated authority measurement.
// Hash order makes ties and missing samples stable across rebuilds.
func bestEgressNode(
	pool PoolAccessor, ip netip.Addr, lines []node.Hash, target string,
	authorities []string, now time.Time, window time.Duration,
) (node.Hash, bool) {
	const (
		noSample = iota
		authoritySample
		targetSample
	)
	bestRank := -1
	var best node.Hash
	var bestLatency time.Duration
	for _, h := range lines {
		entry, ok := pool.GetEntry(h)
		if !ok || !entry.IsHealthy() || entry.GetEgressIP().Unmap() != ip {
			continue
		}
		rank := noSample
		latency, found := lookupRecentDomainLatency(entry, target, now, window)
		if found {
			rank = targetSample
		} else if bestRank < targetSample {
			if latency, found = averageRecentAuthorityLatency(entry, authorities, now, window); found {
				rank = authoritySample
			}
		}
		if rank > bestRank || (rank == bestRank && (latency < bestLatency ||
			(latency == bestLatency && bytes.Compare(h[:], best[:]) < 0))) {
			best, bestRank, bestLatency = h, rank, latency
		}
	}
	return best, bestRank >= 0
}

// compareLatencies determines the latency values for h1 and h2.
// Implements the 3-level comparison logic:
// 1. Target domain present in both and recent.
// 2. Common authority domains present in both and recent.
// 3. Fallback to 0 (empty) for both.
func compareLatencies(
	h1, h2 node.Hash,
	pool PoolAccessor,
	target string,
	authorities []string,
	window time.Duration,
) (time.Duration, time.Duration) {
	e1, ok1 := pool.GetEntry(h1)
	e2, ok2 := pool.GetEntry(h2)
	if !ok1 || !ok2 || e1.LatencyTable == nil || e2.LatencyTable == nil {
		return 0, 0
	}

	now := time.Now()

	// 1. Target domain check.
	// target can be empty if extracted domain is invalid/empty, handle gracefully.
	lat1, ok1 := lookupRecentDomainLatency(e1, target, now, window)
	lat2, ok2 := lookupRecentDomainLatency(e2, target, now, window)
	if ok1 && ok2 {
		return lat1, lat2
	}

	// 2. Authority intersection check.
	lat1, lat2, ok := averageComparableAuthorityLatencies(e1, e2, authorities, now, window)
	if ok {
		return lat1, lat2
	}

	// 3. Fallback.
	return 0, 0
}

func isRecent(t time.Time, now time.Time, window time.Duration) bool {
	return now.Sub(t) <= window
}

// calculateScore computes the score for a node based on platform allocation policy.
// Lower is better.
func calculateScore(leaseCount int64, latency time.Duration, plat *platform.Platform) float64 {
	// If latency is 0 (empty/incompatible), score = LeaseCount strictly.
	if latency <= 0 {
		return float64(leaseCount)
	}

	// Policy-based scoring.
	switch plat.AllocationPolicy {
	case platform.AllocationPolicyPreferLowLatency:
		return float64(latency)
	case platform.AllocationPolicyPreferIdleIP:
		return float64(leaseCount)
	case platform.AllocationPolicyBalanced:
		fallthrough
	default:
		// (LeaseCount + 1) * Latency
		return float64(leaseCount+1) * float64(latency)
	}
}
