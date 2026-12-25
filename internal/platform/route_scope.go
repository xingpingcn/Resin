package platform

import (
	"net/netip"
	"strings"
	"sync"

	"github.com/Resinat/Resin/internal/node"
)

// RouteScope is the platform and optional country selected by the proxy identity.
type RouteScope struct {
	*Platform
	Region string
}

type RouteLookup interface {
	GetPlatform(id string) (*Platform, bool)
	GetPlatformByName(name string) (*Platform, bool)
}

// ResolveRouteScope preserves literal platform names. Otherwise a country code
// selects a region of Default, or a final "-xx" scopes the named platform.
func ResolveRouteScope(pool RouteLookup, selector string) (RouteScope, bool) {
	if selector == "" {
		p, ok := pool.GetPlatform(DefaultPlatformID)
		return RouteScope{Platform: p}, ok && p != nil
	}
	if p, ok := pool.GetPlatformByName(selector); ok && p != nil {
		return RouteScope{Platform: p}, true
	}

	// A bare country (us) and an empty group (-us) both select Default.
	// Only the last dash is structural, so group names may contain dashes.
	i := strings.LastIndexByte(selector, '-')
	if len(selector[i+1:]) != 2 {
		return RouteScope{}, false
	}
	region := strings.ToLower(selector[i+1:])
	if !isLowerAlpha2(region) {
		return RouteScope{}, false
	}
	var p *Platform
	var ok bool
	if i <= 0 {
		p, ok = pool.GetPlatform(DefaultPlatformID)
	} else {
		p, ok = pool.GetPlatformByName(selector[:i])
	}
	return RouteScope{Platform: p, Region: region}, ok && p != nil
}

// Full rebuilds publish both indexes together. Incremental updates remove old
// country membership even if a probe changes the country without changing IP.
type platformViews struct {
	all       *RoutableView
	mu        sync.RWMutex
	byRegion  map[string]*RoutableView
	byNode    map[node.Hash]string
	geoLookup GeoLookupFunc
}

func newPlatformViews(lookup GeoLookupFunc) *platformViews {
	return &platformViews{
		all:       NewRoutableView(),
		byRegion:  make(map[string]*RoutableView),
		byNode:    make(map[node.Hash]string),
		geoLookup: lookup,
	}
}

// setEgress is called on an unpublished view or with mu held.
func (v *platformViews) setEgress(h node.Hash, ip netip.Addr, region string) {
	v.all.SetEgressIP(h, ip)
	if !ip.IsValid() || !isLowerAlpha2(region) {
		region = ""
	}
	if old := v.byNode[h]; old != "" && old != region {
		bucket := v.byRegion[old]
		bucket.Remove(h)
		if bucket.Size() == 0 {
			delete(v.byRegion, old)
		}
		delete(v.byNode, h)
	}
	if region == "" {
		return
	}
	bucket := v.byRegion[region]
	if bucket == nil {
		bucket = NewRoutableView()
		v.byRegion[region] = bucket
	}
	bucket.SetEgressIP(h, ip)
	v.byNode[h] = region
}

var emptyRegionView = NewRoutableView()

// View samples from eligible IPs directly rather than retrying random global
// draws, which would often miss a sparsely represented country.
func (s RouteScope) View() EgressIPView {
	if s.Region == "" {
		return s.Platform.View()
	}
	v := s.view.Load()
	v.mu.RLock()
	bucket := v.byRegion[s.Region]
	v.mu.RUnlock()
	if bucket == nil {
		return emptyRegionView
	}
	return bucket
}

// ContainsLiveEgress also checks probe metadata that may have changed while
// the platform update is still queued.
func (s RouteScope) ContainsLiveEgress(h node.Hash, ip netip.Addr, entry *node.NodeEntry) bool {
	if s.Region == "" {
		return s.Platform.View().ContainsEgress(h, ip)
	}
	v := s.view.Load()
	v.mu.RLock()
	bucket, lookup := v.byRegion[s.Region], v.geoLookup
	v.mu.RUnlock()
	return bucket != nil && bucket.ContainsEgress(h, ip) && strings.EqualFold(entry.GetRegion(lookup), s.Region)
}
