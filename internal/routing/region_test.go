package routing_test

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/routing"
)

func TestRequestRegionRouting(t *testing.T) {
	pool, subs := setupPool(t)
	p, _ := pool.GetPlatform(platID)
	p.SetSubscriptionIDs([]string{"sub-1"})
	primary := makeRoutableNode(t, pool, subs, `{"path":"primary"}`, "10.0.0.1", "example.com", time.Millisecond)
	backup := makeRoutableNode(t, pool, subs, `{"path":"backup"}`, "10.0.0.1", "example.com", time.Second)
	jp := makeRoutableNode(t, pool, subs, `{"path":"jp"}`, "10.0.0.2", "example.com", time.Millisecond)
	j, _ := pool.GetEntry(jp)
	j.SetEgressRegion("jp")
	pool.NotifyNodeDirty(jp)
	router := makeRouter(pool, nil)
	for _, tc := range []struct {
		suffix, account, hash string
		created               bool
	}{
		{"-us", "", primary.Hex(), false},
		{"-US", "sam", primary.Hex(), true},
		{"-jp", "sam", jp.Hex(), true},
		{"-us", "sam", primary.Hex(), false},
		{"-jp", "sam", jp.Hex(), false},
	} {
		res, err := router.RouteRequest(platName+tc.suffix, tc.account, "example.com")
		if err != nil || res.NodeHash.Hex() != tc.hash || res.LeaseCreated != tc.created || res.PlatformID != platID {
			t.Fatalf("request %+v: got %+v, %v", tc, res, err)
		}
	}
	if p.View().EgressIPCount() != 2 {
		t.Fatal("unexpected unfiltered egress count")
	}
	for _, suffix := range []string{"-hk", "-zz"} {
		if _, err := router.RouteRequest(platName+suffix, "sam", "example.com"); !errors.Is(err, routing.ErrNoAvailableNodes) {
			t.Fatalf("%s should not fall back: %v", suffix, err)
		}
	}
	if _, err := router.RouteRequest("missing-us", "sam", "example.com"); !errors.Is(err, routing.ErrPlatformNotFound) {
		t.Fatalf("unknown group: %v", err)
	}
	scoped := routing.LeaseAccount("us", "sam")
	if scoped == routing.LeaseAccount("", scoped) {
		t.Fatal("literal account collides with scoped account")
	}
	original := router.ReadLease(model.LeaseKey{PlatformID: platID, Account: scoped})
	if original == nil {
		t.Fatal("missing region lease")
	}
	restored := makeRouter(pool, nil)
	restored.RestoreLeases([]model.Lease{*original})
	entry, _ := pool.GetEntry(primary)
	entry.Outbound.Store(nil)
	pool.NotifyNodeDirty(primary)
	res, err := restored.RouteRequest(platName+"-us", "sam", "example.com")
	if err != nil || res.LeaseCreated || res.NodeHash != backup || res.EgressIP.String() != "10.0.0.1" {
		t.Fatalf("same IP backup: %+v %v", res, err)
	}
	j.SetEgressRegion("hk")
	if _, err := router.RouteRequest(platName+"-jp", "sam", "example.com"); !errors.Is(err, routing.ErrNoAvailableNodes) {
		t.Fatalf("stale country: %v", err)
	}
	pool.NotifyNodeDirty(jp)
	if _, err := router.RouteRequest(platName+"-jp", "", "example.com"); !errors.Is(err, routing.ErrNoAvailableNodes) {
		t.Fatalf("old country still available: %v", err)
	}
	if res, err := router.RouteRequest(platName+"-hk", "", "example.com"); err != nil || res.NodeHash != jp {
		t.Fatalf("updated country: %+v %v", res, err)
	}
	if router.DeleteAllLeases(platID) != 1 {
		t.Fatal("regional lease not managed under base platform")
	}
}

func TestRegionalSelectorCompatibility(t *testing.T) {
	pool, subs := setupPool(t)
	base := platform.NewPlatform("base", "team-one", nil, []string{"!us"})
	pool.RegisterPlatform(base)
	pool.RegisterPlatform(platform.NewPlatform(platform.DefaultPlatformID, platform.DefaultPlatformName, nil, nil))
	makeRoutableNode(t, pool, subs, `{"path":"only"}`, "10.0.0.1", "example.com", time.Millisecond)
	router := makeRouter(pool, nil)
	if _, err := router.RouteRequest("team-one-us", "", "example.com"); !errors.Is(err, routing.ErrNoAvailableNodes) {
		t.Fatalf("static exclusions must apply: %v", err)
	}
	if _, err := router.RouteRequest("team-one-usa", "", "example.com"); !errors.Is(err, routing.ErrPlatformNotFound) {
		t.Fatalf("invalid suffix: %v", err)
	}
	if res, err := router.RouteRequest("-us", "", "example.com"); err != nil || res.PlatformID != platform.DefaultPlatformID {
		t.Fatalf("default region: %+v %v", res, err)
	}
	literal := platform.NewPlatform("literal", "team-one-us", nil, nil)
	pool.RegisterPlatform(literal)
	if s, ok := platform.ResolveRouteScope(pool, literal.Name); !ok || s.Platform != literal || s.Region != "" {
		t.Fatalf("literal platform: %+v", s)
	}
	if s, ok := platform.ResolveRouteScope(pool, "team-one-JP"); !ok || s.Platform != base || s.Region != "jp" {
		t.Fatalf("group with dash: %+v", s)
	}
	if got := router.SnapshotIPLoad(platform.DefaultPlatformID)[netip.MustParseAddr("10.0.0.1")]; got != 0 {
		t.Fatalf("random request unexpectedly created a lease: %d", got)
	}
}

func TestRegionOnlyAndGroupIsolation(t *testing.T) {
	pool, subs := setupPool(t)
	defaultPlat := platform.NewPlatform(platform.DefaultPlatformID, platform.DefaultPlatformName, nil, nil)
	pool.RegisterPlatform(defaultPlat)
	a := platform.NewPlatform("group-a", "a", nil, nil)
	a.SetSubscriptionIDs([]string{"sub-1"})
	pool.RegisterPlatform(a)
	b := platform.NewPlatform("group-b", "b", nil, nil)
	b.SetSubscriptionIDs([]string{"sub-2"})
	pool.RegisterPlatform(b)
	h := makeRoutableNode(t, pool, subs, `{"tag":"jp"}`, "192.0.2.10", "example.com", time.Millisecond)
	pool.RebuildAllPlatforms()
	router := makeRouter(pool, nil)
	for _, tc := range []struct {
		selector, id string
		created      bool
	}{
		{"us", defaultPlat.ID, true},
		{"-US", defaultPlat.ID, false},
		{"Default-us", defaultPlat.ID, false},
		{"", defaultPlat.ID, true},
		{"a-us", a.ID, true},
		{"a", a.ID, true},
		{"a-US", a.ID, false},
	} {
		got, err := router.RouteRequest(tc.selector, "user1", "example.com")
		if err != nil || got.NodeHash != h || got.PlatformID != tc.id || got.LeaseCreated != tc.created {
			t.Fatalf("selector %q: got %+v, err=%v", tc.selector, got, err)
		}
	}
	for _, selector := range []string{"b-us", "b", "jp", "a-jp"} {
		if _, err := router.RouteRequest(selector, "user1", "example.com"); !errors.Is(err, routing.ErrNoAvailableNodes) {
			t.Fatalf("%q leaked out of scope: %v", selector, err)
		}
	}
	// A real platform named after a country still takes precedence.
	literal := platform.NewPlatform("literal-us", "us", nil, []string{"jp"})
	pool.RegisterPlatform(literal)
	pool.RebuildPlatform(literal)
	if _, err := router.RouteRequest("us", "user1", "example.com"); !errors.Is(err, routing.ErrNoAvailableNodes) {
		t.Fatalf("real platform was bypassed: %v", err)
	}
}

func TestRegionViewTracksFullRebuildAndUnknownExit(t *testing.T) {
	pool, subs := setupPool(t)
	h := makeRoutableNode(t, pool, subs, "{}", "203.0.113.7", "example.com", time.Millisecond)
	p, _ := pool.GetPlatform(platID)
	entry, _ := pool.GetEntry(h)
	us := platform.RouteScope{Platform: p, Region: "us"}
	jp := platform.RouteScope{Platform: p, Region: "jp"}
	rebuild := func(geo platform.GeoLookupFunc) {
		p.FullRebuild(pool.Range, pool.MakeSubLookup(), geo)
	}
	rebuild(nil)
	if !p.View().Contains(h) || us.View().Contains(h) || jp.View().Contains(h) {
		t.Fatal("an unknown exit must be eligible only without a requested region")
	}
	rebuild(func(netip.Addr) string { return "us" })
	if !us.View().Contains(h) || jp.View().Contains(h) {
		t.Fatal("rebuild did not index the resolved GeoIP country")
	}
	entry.SetEgressRegion("jp")
	rebuild(func(netip.Addr) string { return "us" })
	if us.View().Contains(h) || !jp.View().Contains(h) {
		t.Fatal("new probe country must replace the old GeoIP membership")
	}
	entry.SetEgressIP(netip.Addr{})
	pool.NotifyNodeDirty(h)
	if p.View().Contains(h) || jp.View().Contains(h) {
		t.Fatal("a lost egress address must invalidate every view")
	}
}
