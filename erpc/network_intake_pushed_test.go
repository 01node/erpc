package erpc

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/telemetry"
	"github.com/erpc/erpc/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() {
	util.ConfigureTestLogger()
}

// pushCheckNetwork runs two wss sources, a-ws and b-ws, of one chain at
// 1000, each vendor set by configure; their polls run every 30s, so their
// heads come from their pushes. It returns once both subscribed.
func pushCheckNetwork(t *testing.T, configure func(v *mockWsVendor)) (*mockChain, *mockWsVendor, *mockWsVendor, *Network) {
	t.Helper()
	setupGock()
	t.Cleanup(util.ResetGock)
	prevRetry := pushedRetryAfter.Load()
	pushedRetryAfter.Store(50 * time.Millisecond)
	t.Cleanup(func() { pushedRetryAfter.Store(prevRetry) })

	chain := newMockChain(1000, false)
	a, aURL := newMockWsVendor(t, chain, configure)
	b, bURL := newMockWsVendor(t, chain, configure)
	ups := []*common.UpstreamConfig{sourceUpstream("a-ws", aURL, common.SubscriptionSourceAlways), sourceUpstream("b-ws", bURL, common.SubscriptionSourceAlways)}
	for _, u := range ups {
		u.Evm.StatePollerInterval = common.Duration(30 * time.Second)
	}
	network, _, _ := sourcesNetwork(t, sourcesConfig(nil, ups...))
	require.Eventually(t, func() bool { return a.subscribes.Load() > 0 && b.subscribes.Load() > 0 },
		5*time.Second, 10*time.Millisecond, "both sources subscribe")
	return chain, a, b, network
}

// numberOnly reports whether intake takes upstreamId's pushes by number.
func numberOnly(network *Network, upstreamId string) bool {
	network.intake.pushMu.Lock()
	defer network.intake.pushMu.Unlock()
	h := network.intake.pushes[upstreamId]
	return h != nil && h.numberOnly
}

// advancePinned adds a block and waits until it is pinned with its
// canonical hash.
func advancePinned(t *testing.T, chain *mockChain, network *Network) int64 {
	t.Helper()
	n := chain.advance()
	require.Eventually(t, func() bool {
		h, ok := network.chainTracker.HashAt(n)
		return ok && pinned(network) == n && h == chain.Hash(n)
	}, 5*time.Second, 10*time.Millisecond, "block %d pins with its canonical hash", n)
	return n
}

func sourceHeads(upstreamId, outcome string) float64 {
	return metricSum(telemetry.MetricChainTrackerSourceHeadsTotal, map[string]string{"upstream": upstreamId, "outcome": outcome})
}

// Pushes that chain, each one's parent the hash pushed one number below,
// cost no request: no by-hash lookup, and each header goes in as pushed.
func TestPushIntake_ChainingPushesAskNothing(t *testing.T) {
	chain, a, b, network := pushCheckNetwork(t, nil)
	for range 6 {
		advancePinned(t, chain, network)
	}
	assert.Zero(t, a.byHashAsks.Load(), "no lookup on a source whose pushes chain")
	assert.Zero(t, b.byHashAsks.Load(), "no lookup on a source whose pushes chain")
	assert.False(t, numberOnly(network, "a-ws"))
	assert.False(t, numberOnly(network, "b-ws"))
}

// A push whose parent is not the hash pushed one number below is looked up
// by hash on its own node. A real reorg: the node still holds the block it
// pushed, so nothing changes; one null (a node that drops side blocks)
// followed by a push that chains, then another null, is no repetition
// either: never number-only.
func TestPushIntake_ReorgNeverDemotes(t *testing.T) {
	t.Run("OldBlockFoundByHash", func(t *testing.T) {
		chain, a, _, network := pushCheckNetwork(t, nil)
		advancePinned(t, chain, network)
		advancePinned(t, chain, network)
		for range 2 {
			asks, found := a.byHashAsks.Load(), a.byHashFound.Load()
			chain.reorg(1)
			require.Eventually(t, func() bool { return a.byHashAsks.Load() > asks && a.byHashFound.Load() > found },
				5*time.Second, 10*time.Millisecond, "the contradicting push is looked up, and the node serves the side block")
		}
		advancePinned(t, chain, network)
		assert.False(t, numberOnly(network, "a-ws"), "a reorg never makes pushes number-only")
		assert.False(t, numberOnly(network, "b-ws"), "a reorg never makes pushes number-only")
	})

	t.Run("SingleNullThenChainingPush", func(t *testing.T) {
		chain, a, b, network := pushCheckNetwork(t, nil)
		advancePinned(t, chain, network)
		advancePinned(t, chain, network)
		for range 2 {
			asks := a.byHashAsks.Load()
			a.nullByHash.Store(1)
			b.nullByHash.Store(1)
			chain.reorg(1)
			require.Eventually(t, func() bool { return a.byHashAsks.Load() > asks && a.nullByHash.Load() == 0 },
				5*time.Second, 10*time.Millisecond, "the contradicting push is looked up, and the node answers null")
			time.Sleep(50 * time.Millisecond)
			advancePinned(t, chain, network)
		}
		assert.False(t, numberOnly(network, "a-ws"), "single nulls with chaining pushes between never make pushes number-only")
		assert.False(t, numberOnly(network, "b-ws"), "single nulls with chaining pushes between never make pushes number-only")
	})
}

// Every node pushes the same hash, one it does not hold (spec §19 U8 with
// every voter forging alike). After two contradicting pushes in a row
// whose hash the node answers null for, its pushes count only for their
// numbers: each block is fetched by number and goes in once, as the
// node's stream, with its canonical hash; no forged hash is pinned from
// then on. A fetch that answers null is retried once; one that fails
// twice drops the number, and the forged push never goes in.
func TestPushIntake_ForgedPushesGoNumberOnly(t *testing.T) {
	chain, a, b, network := pushCheckNetwork(t, func(v *mockWsVendor) { v.forgeHashes.Store(true) })
	require.Eventually(t, func() bool {
		if numberOnly(network, "a-ws") && numberOnly(network, "b-ws") {
			return true
		}
		chain.advance()
		return false
	}, 10*time.Second, 150*time.Millisecond, "both sources go number-only")
	assert.LessOrEqual(t, chain.Head(), int64(1004), "demoted after the second contradicting push's lookup")

	demotedAt := chain.Head()
	var forgedPinned atomic.Value
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Millisecond):
			}
			if c, ok := network.chainTracker.Tip(); ok && int64(c.Number) > demotedAt+1 {
				if h := fmt.Sprintf("0x%x", c.Hash); strings.HasPrefix(h, "0xdead") {
					forgedPinned.Store(h)
				}
			}
		}
	}()

	// One block goes in before the lookup of its parent's hash returned.
	advancePinned(t, chain, network)
	dup := sourceHeads("a-ws", "duplicate")
	for range 4 {
		advancePinned(t, chain, network)
	}
	assert.Equal(t, dup, sourceHeads("a-ws", "duplicate"), "one intake per block: no duplicate outcome")
	network.intake.mu.Lock()
	streamed := network.intake.streams["a-ws"]
	network.intake.mu.Unlock()
	assert.Equal(t, chain.Head(), streamed, "a number-only source's fetched heads are its stream")

	t.Run("FetchNullRetriedOnce", func(t *testing.T) {
		a.nullByNumber.Store(1)
		b.nullByNumber.Store(1)
		n := advancePinned(t, chain, network)
		assert.GreaterOrEqual(t, a.numberAsked(n), 2, "the null fetch is retried")
	})

	t.Run("FailedFetchDropsTheNumber", func(t *testing.T) {
		a.nullByNumber.Store(2)
		b.nullByNumber.Store(2)
		n := chain.advance()
		require.Eventually(t, func() bool { return a.numberAsked(n) >= 2 && b.numberAsked(n) >= 2 },
			5*time.Second, 10*time.Millisecond, "fetched twice")
		time.Sleep(200 * time.Millisecond)
		assert.Less(t, pinned(network), n, "a number its node serves no block for is dropped")
		next := advancePinned(t, chain, network)
		if h, ok := network.chainTracker.HashAt(next - 1); ok {
			assert.Equal(t, chain.Hash(next-1), h, "the dropped number is never pinned with the pushed hash")
		}
	})

	close(stop)
	<-sampled
	assert.Nil(t, forgedPinned.Load(), "no forged hash is pinned once the sources are number-only")
}

// A number-only primary still streams: the fallback tier's newHeads stay
// held, and a client gets each canonical head once, in order.
func TestPushIntake_NumberOnlyPrimaryHoldsFallback(t *testing.T) {
	_, fallback, nw, addr := fallbackHeadsServer(t, true, func(v *mockWsVendor) { v.forgeHashes.Store(true) })
	require.Eventually(t, func() bool { return numberOnly(nw, "ws-primary") }, 10*time.Second, 20*time.Millisecond,
		"the forging primary goes number-only")

	client := dialWs(t, addr)
	defer client.Close()
	subscribeNewHeads(t, client)
	prev := int64(0)
	for range 8 {
		n, head := nextNewHead(t, client, 10*time.Second)
		if prev != 0 {
			require.Equal(t, prev+1, n, "heads arrive once each, in order")
		}
		prev = n
		hash, _ := head["hash"].(string)
		require.False(t, strings.HasPrefix(hash, "0xdead"), "head %d carries its canonical hash, not the pushed one", n)
		require.True(t, nw.intake.holdsFallback(), "the number-only primary still leads")
	}
	assert.Zero(t, fallback.subscribes.Load(), "no newHeads subscribe on the fallback")
}

// A node whose forged pushes integrity rejects (blockHashRecompute) is
// left to integrity (spec §19 U8): a push intake rejected is never
// remembered, so the next push is checked against nothing. No lookup, the
// node never goes number-only, and every forgery counts gated_integrity.
func TestPushIntake_GatedForgeriesAreNoEvidence(t *testing.T) {
	setupGock()
	t.Cleanup(util.ResetGock)
	chain := newMockChain(1000, false)
	chain.verifyAt(t, 1000)
	a, aURL := newMockWsVendor(t, chain, func(v *mockWsVendor) { v.forgeHashes.Store(true) })
	b, bURL := newMockWsVendor(t, chain, nil)
	ups := []*common.UpstreamConfig{sourceUpstream("a-ws", aURL, common.SubscriptionSourceAlways), sourceUpstream("b-ws", bURL, common.SubscriptionSourceAlways)}
	for _, u := range ups {
		u.Evm.StatePollerInterval = common.Duration(30 * time.Second)
	}
	network, _, _ := sourcesNetwork(t, sourcesConfig(func(nw *common.NetworkConfig) {
		nw.Integrity = &common.IntegrityConfig{IntegritySettings: common.IntegritySettings{Level: "intrinsic"}}
	}, ups...))
	require.Eventually(t, func() bool { return a.subscribes.Load() > 0 && b.subscribes.Load() > 0 },
		5*time.Second, 10*time.Millisecond, "both sources subscribe")

	gated := sourceHeads("a-ws", "gated_integrity")
	const blocks = 6
	for range blocks {
		chain.verifyAt(t, chain.Head()+1)
		advancePinned(t, chain, network)
	}
	require.Eventually(t, func() bool { return sourceHeads("a-ws", "gated_integrity")-gated == blocks },
		5*time.Second, 10*time.Millisecond, "every forgery counts gated_integrity")
	time.Sleep(100 * time.Millisecond)
	assert.Zero(t, a.byHashAsks.Load(), "a rejected push is no evidence: no lookup")
	assert.False(t, numberOnly(network, "a-ws"), "a node integrity already gates is never number-only")
}

// A node that answers a block it does not hold with a "block not found"
// error, not null, is demoted the same way: the error is missing data.
func TestPushIntake_ForgedPushesNotFoundErrorGoNumberOnly(t *testing.T) {
	chain, _, _, network := pushCheckNetwork(t, func(v *mockWsVendor) {
		v.forgeHashes.Store(true)
		v.notFoundByHash.Store(true)
	})
	require.Eventually(t, func() bool {
		if numberOnly(network, "a-ws") && numberOnly(network, "b-ws") {
			return true
		}
		chain.advance()
		return false
	}, 10*time.Second, 150*time.Millisecond, "both sources go number-only")
}
