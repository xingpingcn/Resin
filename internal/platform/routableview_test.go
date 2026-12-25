package platform

import (
	"math/rand/v2"
	"net/netip"
	"strconv"
	"sync"
	"testing"

	"github.com/Resinat/Resin/internal/node"
)

func makeHash(data string) node.Hash {
	return node.HashFromRawOptions([]byte(data))
}

func TestRoutableView_AddRemoveContains(t *testing.T) {
	rv := NewRoutableView()
	h1 := makeHash(`{"type":"ss","server":"1.1.1.1"}`)
	h2 := makeHash(`{"type":"ss","server":"2.2.2.2"}`)

	rv.Add(h1)
	rv.Add(h2)
	rv.Add(h1) // duplicate add

	if rv.Size() != 2 {
		t.Fatalf("expected size 2, got %d", rv.Size())
	}
	if !rv.Contains(h1) || !rv.Contains(h2) {
		t.Fatal("should contain both hashes")
	}

	rv.Remove(h1)
	if rv.Contains(h1) {
		t.Fatal("should not contain h1 after remove")
	}
	if rv.Size() != 1 {
		t.Fatalf("expected size 1, got %d", rv.Size())
	}

	// Remove non-existent — no-op.
	rv.Remove(h1)
	if rv.Size() != 1 {
		t.Fatal("size should still be 1")
	}
}

func TestRoutableView_RandomPick_Empty(t *testing.T) {
	rv := NewRoutableView()
	rng := rand.New(rand.NewPCG(1, 2))
	_, ok := rv.RandomPick(rng)
	if ok {
		t.Fatal("should return ok=false for empty view")
	}
}

func TestRoutableView_RandomPick_Single(t *testing.T) {
	rv := NewRoutableView()
	h := makeHash(`{"type":"ss"}`)
	rv.Add(h)

	rng := rand.New(rand.NewPCG(1, 2))
	got, ok := rv.RandomPick(rng)
	if !ok || got != h {
		t.Fatalf("expected %s, got %s (ok=%v)", h.Hex(), got.Hex(), ok)
	}
}

func TestRoutableView_RandomPick_Distribution(t *testing.T) {
	rv := NewRoutableView()
	hashes := make([]node.Hash, 100)
	for i := range hashes {
		h := makeHash(`{"type":"ss","id":` + string(rune('A'+i%26)) + `,"n":` + strconv.Itoa(i) + `}`)
		hashes[i] = h
		rv.Add(h)
	}

	rng := rand.New(rand.NewPCG(42, 99))
	picked := make(map[node.Hash]int)
	for i := 0; i < 10000; i++ {
		h, ok := rv.RandomPick(rng)
		if !ok {
			t.Fatal("should always pick from non-empty view")
		}
		picked[h]++
	}

	// Verify reasonable distribution (each hash picked at least once in 10k picks of 100 items).
	if len(picked) < 50 {
		t.Fatalf("poor distribution: only %d of 100 items picked", len(picked))
	}
}

func TestRoutableView_EgressGroupsSampleIPUniformlyAndTrackMembership(t *testing.T) {
	rv := NewRoutableView()
	sharedIP := netip.MustParseAddr("198.51.100.1")
	uniqueIP := netip.MustParseAddr("198.51.100.2")
	shared := make([]node.Hash, 12)
	for i := range shared {
		shared[i] = makeHash(`{"shared":` + strconv.Itoa(i) + `}`)
		rv.SetEgressIP(shared[i], sharedIP)
	}
	unique := makeHash(`{"unique":true}`)
	rv.SetEgressIP(unique, uniqueIP)

	if got := rv.EgressIPCount(); got != 2 {
		t.Fatalf("expected 2 unique egress IPs, got %d", got)
	}
	rng := rand.New(rand.NewPCG(7, 13))
	counts := map[netip.Addr]int{}
	for i := 0; i < 6000; i++ {
		ip, hashes, ok := rv.RandomPickEgressGroup(rng)
		if !ok || len(hashes) == 0 {
			t.Fatal("expected a nonempty egress IP group")
		}
		counts[ip]++
		for _, h := range hashes {
			if !rv.Contains(h) {
				t.Fatalf("group %s includes a non-routable hash %s", ip, h)
			}
			if ip == sharedIP && h == unique || ip == uniqueIP && h != unique {
				t.Fatalf("egress group %s contains a hash from the wrong IP", ip)
			}
		}
	}
	if counts[sharedIP] < 2700 || counts[sharedIP] > 3300 {
		t.Fatalf("IP sampling is biased by per-IP line count: shared=%d unique=%d", counts[sharedIP], counts[uniqueIP])
	}

	rv.SetEgressIP(shared[0], uniqueIP)
	ip, hashes, ok := rv.RandomPickEgressGroup(rand.New(rand.NewPCG(1, 1)))
	if !ok || rv.EgressIPCount() != 2 || len(hashes) == 0 || ip == (netip.Addr{}) {
		t.Fatalf("re-IP update should keep both groups routable; got ip=%s hashes=%d ok=%v", ip, len(hashes), ok)
	}
	rv.Remove(shared[1])
	if rv.Size() != 12 || rv.EgressIPCount() != 2 {
		t.Fatalf("remove did not update node and IP groups: nodes=%d ips=%d", rv.Size(), rv.EgressIPCount())
	}
	rv.Clear()
	if rv.EgressIPCount() != 0 {
		t.Fatalf("Clear left %d stale egress groups", rv.EgressIPCount())
	}
}

func TestRoutableView_Clear(t *testing.T) {
	rv := NewRoutableView()
	for i := 0; i < 10; i++ {
		rv.Add(makeHash(`{"n":` + strconv.Itoa(i) + `}`))
	}
	if rv.Size() != 10 {
		t.Fatal("expected 10")
	}
	rv.Clear()
	if rv.Size() != 0 {
		t.Fatalf("expected 0 after clear, got %d", rv.Size())
	}
}

func TestRoutableView_Range(t *testing.T) {
	rv := NewRoutableView()
	h1 := makeHash(`{"a":1}`)
	h2 := makeHash(`{"a":2}`)
	rv.Add(h1)
	rv.Add(h2)

	seen := make(map[node.Hash]bool)
	rv.Range(func(h node.Hash) bool {
		seen[h] = true
		return true
	})
	if len(seen) != 2 {
		t.Fatalf("expected 2 in range, got %d", len(seen))
	}
}

func TestRoutableView_ConcurrentAddRemove(t *testing.T) {
	rv := NewRoutableView()
	hashes := make([]node.Hash, 200)
	for i := range hashes {
		hashes[i] = makeHash(`{"type":"ss","idx":` + strconv.Itoa(i) + `}`)
	}

	var wg sync.WaitGroup
	// Add all concurrently.
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				rv.Add(hashes[base*20+j])
			}
		}(i)
	}
	wg.Wait()

	if rv.Size() != 200 {
		t.Fatalf("expected 200 after concurrent add, got %d", rv.Size())
	}

	// Remove half concurrently.
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				rv.Remove(hashes[base*20+j])
			}
		}(i)
	}
	wg.Wait()

	if rv.Size() != 100 {
		t.Fatalf("expected 100 after concurrent remove, got %d", rv.Size())
	}
}

func TestRoutableView_EgressRemovalAndReassignment(t *testing.T) {
	rv := NewRoutableView()
	a, b, c := makeHash("a"), makeHash("b"), makeHash("c")
	ip := netip.MustParseAddr("192.0.2.9")
	other := netip.MustParseAddr("2001:db8::1")
	for _, h := range []node.Hash{a, b, c} {
		rv.Add(h)
		rv.SetEgressIP(h, ip)
	}
	rv.SetEgressIP(b, netip.MustParseAddr("::ffff:192.0.2.9"))
	rv.SetEgressIP(a, other)
	rv.Remove(c)
	rv.Remove(c)
	rv.SetEgressIP(b, other)
	rv.Remove(a)
	rng := rand.New(rand.NewPCG(3, 4))
	check := func() {
		t.Helper()
		got, lines, ok := rv.RandomPickEgressGroup(rng)
		if !ok || got != other || len(lines) != 1 || lines[0] != b || rv.Size() != 1 || rv.EgressIPCount() != 1 {
			t.Fatalf("inconsistent view: ip=%s lines=%v nodes=%d groups=%d", got, lines, rv.Size(), rv.EgressIPCount())
		}
		lines[0] = a // snapshots must not alias the live group
	}
	check()
	check()
	rv.SetEgressIP(b, netip.Addr{})
	if rv.Size() != 0 || rv.EgressIPCount() != 0 || rv.Contains(b) {
		t.Fatal("invalid egress left a routable node")
	}
}

func TestRoutableView_ConcurrentEgressChurn(t *testing.T) {
	rv := NewRoutableView()
	var hashes [64]node.Hash
	for i := range hashes {
		hashes[i] = makeHash(strconv.Itoa(i))
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := range 9 {
		wg.Go(func() {
			<-start
			rng := rand.New(rand.NewPCG(41, uint64(worker)))
			if worker == 8 {
				for range 48 {
					rv.Clear()
				}
				return
			}
			for range 1500 {
				if worker < 4 {
					h := hashes[rng.IntN(len(hashes))]
					if rng.IntN(4) == 0 {
						rv.Remove(h)
					} else {
						rv.SetEgressIP(h, netip.AddrFrom4([4]byte{192, 0, 2, byte(1 + rng.IntN(5))}))
					}
					continue
				}
				ip, lines, ok := rv.RandomPickEgressGroup(rng)
				if ok && (!ip.IsValid() || len(lines) == 0) {
					t.Error("returned an empty group")
					return
				}
				seen := make(map[node.Hash]bool)
				for _, h := range lines {
					if seen[h] {
						t.Error("duplicate group member")
						return
					}
					seen[h] = true
				}
				rv.RandomPick(rng)
			}
		})
	}
	close(start)
	wg.Wait()
	// Cross-check both indexes after all writers stop, before clearing anything.
	seen := make(map[node.Hash]bool)
	for idx, g := range rv.groups {
		if at, ok := rv.groupByIP[g.ip]; !ok || at != idx || len(g.nodes) == 0 {
			t.Fatalf("inconsistent group for %s", g.ip)
		}
		for pos, h := range g.nodes {
			if seen[h] || !rv.Contains(h) || rv.members[h] != (membership{ip: g.ip, pos: pos}) {
				t.Fatalf("duplicate or missing member %s", h)
			}
			seen[h] = true
		}
	}
	rv.Range(func(h node.Hash) bool {
		if !seen[h] {
			t.Errorf("node %s not grouped", h)
		}
		return true
	})
	if rv.Size() != len(seen) || len(rv.members) != len(seen) || rv.EgressIPCount() != len(rv.groupByIP) {
		t.Fatalf("inconsistent counts: nodes=%d groups=%d", rv.Size(), rv.EgressIPCount())
	}
	for _, h := range hashes {
		rv.Remove(h)
	}
	if rv.Size() != 0 || rv.EgressIPCount() != 0 {
		t.Fatal("removing all nodes left stale group membership")
	}
}
