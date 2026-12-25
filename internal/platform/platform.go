package platform

import (
	"net/netip"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Resinat/Resin/internal/node"
)

// DefaultPlatformID is the well-known UUID of the built-in Default platform.
const DefaultPlatformID = "00000000-0000-0000-0000-000000000000"

// DefaultPlatformName is the built-in platform name.
const DefaultPlatformName = "Default"

// GeoLookupFunc resolves an IP address to a lowercase ISO country code.
type GeoLookupFunc func(netip.Addr) string

// PoolRangeFunc iterates all nodes in the global pool.
type PoolRangeFunc func(fn func(node.Hash, *node.NodeEntry) bool)

// GetEntryFunc retrieves a node entry from the global pool by hash.
type GetEntryFunc func(node.Hash) (*node.NodeEntry, bool)

// Platform represents a routing platform with its filtered routable view.
type Platform struct {
	ID   string
	Name string

	// Filter configuration.
	subscriptionIDs map[string]struct{} // compiled once before publication
	RegexFilters    node.TagFilter
	RegionFilters   []string // lowercase ISO codes, supports negation "!xx"

	// Other config fields.
	StickyTTLNs                      int64
	ReverseProxyMissAction           string
	ReverseProxyEmptyAccountBehavior string
	ReverseProxyFixedAccountHeader   string
	ReverseProxyFixedAccountHeaders  []string
	AllocationPolicy                 AllocationPolicy
	PassiveCircuitBreakerDisabled    bool

	// Routable view & its lock.
	// viewMu serializes both FullRebuild and NotifyDirty.
	view   atomic.Pointer[platformViews]
	viewMu sync.Mutex
}

// NewPlatform creates a Platform with an empty routable view.
// The regex slice is treated as MUST rules for compatibility with internal callers.
func NewPlatform(id, name string, regexFilters []*regexp.Regexp, regionFilters []string) *Platform {
	return NewPlatformWithTagFilter(id, name, node.TagFilter{Must: regexFilters}, regionFilters)
}

// NewPlatformWithTagFilter creates a Platform with compiled line-oriented tag rules.
func NewPlatformWithTagFilter(id, name string, regexFilters node.TagFilter, regionFilters []string) *Platform {
	p := &Platform{
		ID:            id,
		Name:          name,
		RegexFilters:  regexFilters,
		RegionFilters: regionFilters,
	}
	p.view.Store(newPlatformViews(nil))
	return p
}

// SetSubscriptionIDs restricts a platform to the selected subscription sources.
// Like tag filters, the set must be configured before publishing the platform.
func (p *Platform) SetSubscriptionIDs(ids []string) {
	p.subscriptionIDs = nil
	if len(ids) > 0 {
		p.subscriptionIDs = make(map[string]struct{}, len(ids))
		for _, id := range ids {
			p.subscriptionIDs[id] = struct{}{}
		}
	}
}

// MatchSources applies subscription scope and tag rules in one pass for both
// routing and preview. A match requires a currently enabled holder.
func (p *Platform) MatchSources(entry *node.NodeEntry, subLookup node.SubLookupFunc) bool {
	return subLookup != nil && entry.MatchTagFilterForSubscriptions(p.RegexFilters, p.subscriptionIDs, subLookup)
}

// View returns the platform's routable view as a read-only interface.
// External callers cannot Add/Remove/Clear — only FullRebuild and NotifyDirty can mutate.
func (p *Platform) View() EgressIPView {
	return p.view.Load().all
}

// FullRebuild publishes a complete replacement so readers (in particular
// sticky leases) never observe an empty or partly populated rebuild.
// Acquires viewMu — any concurrent NotifyDirty calls block until rebuild completes.
func (p *Platform) FullRebuild(
	poolRange PoolRangeFunc,
	subLookup node.SubLookupFunc,
	geoLookup GeoLookupFunc,
) {
	p.viewMu.Lock()
	defer p.viewMu.Unlock()

	next := newPlatformViews(geoLookup)
	poolRange(func(h node.Hash, entry *node.NodeEntry) bool {
		ip, region := p.routableEgress(entry, subLookup, geoLookup)
		if ip.IsValid() {
			next.setEgress(h, ip, region)
		}
		return true
	})
	p.view.Store(next)
}

// NotifyDirty re-evaluates a single node and adds/removes it from the view.
// Acquires viewMu — serialized with FullRebuild.
func (p *Platform) NotifyDirty(
	h node.Hash,
	getEntry GetEntryFunc,
	subLookup node.SubLookupFunc,
	geoLookup GeoLookupFunc,
) {
	p.viewMu.Lock()
	defer p.viewMu.Unlock()

	var ip netip.Addr
	var region string
	if entry, ok := getEntry(h); ok {
		ip, region = p.routableEgress(entry, subLookup, geoLookup)
	}
	v := p.view.Load()
	v.mu.Lock()
	defer v.mu.Unlock()
	v.geoLookup = geoLookup
	v.setEgress(h, ip, region)
}

// routableEgress returns the probed address and region of an eligible node.
func (p *Platform) routableEgress(
	entry *node.NodeEntry,
	subLookup node.SubLookupFunc,
	geoLookup GeoLookupFunc,
) (netip.Addr, string) {
	// 1. Only healthy nodes with a matching, enabled source are routable.
	if !entry.IsHealthy() || !p.MatchSources(entry, subLookup) {
		return netip.Addr{}, ""
	}

	// 2. Egress IP must be known.
	egressIP := entry.GetEgressIP()
	if !egressIP.IsValid() {
		return netip.Addr{}, ""
	}

	// 3. Has at least one latency record.
	if !entry.HasLatency() {
		return netip.Addr{}, ""
	}

	// 4. Always index the egress region. Static filters still bound what
	// a request can select; an unknown region remains in the unfiltered view only.
	region := strings.ToLower(entry.GetRegion(geoLookup))
	if !MatchRegionFilter(region, p.RegionFilters) {
		return netip.Addr{}, ""
	}
	return egressIP, region
}

// MatchRegionFilter applies include/exclude region filters.
// Positive entries (xx) build an include set; negative entries (!xx) build an exclude set.
// Unknown regions never match when region filters are configured.
// Final result is: region known AND (include empty OR region in include) AND (region not in exclude).
func MatchRegionFilter(region string, filters []string) bool {
	if len(filters) == 0 {
		return true
	}
	if region == "" {
		return false
	}

	included := false
	hasInclude := false

	for _, filter := range filters {
		if len(filter) > 0 && filter[0] == '!' {
			if region == filter[1:] {
				return false
			}
			continue
		}
		hasInclude = true
		if region == filter {
			included = true
		}
	}

	if hasInclude && !included {
		return false
	}
	return true
}
