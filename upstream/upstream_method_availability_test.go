package upstream

import (
	"context"
	"math"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
)

// blockAvailability.methods: a pruned node keeps state for fewer blocks than
// receipts and logs. Each method is gated by its own bound; a method no entry
// matches, and the upstream-wide readers, keep the top-level one.
func TestEvmAssertBlockAvailability_MethodBounds(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	newUpstream := func(ba *common.EvmBlockAvailabilityConfig, tolerance int64) *Upstream {
		return &Upstream{
			config: &common.UpstreamConfig{
				Type: common.UpstreamTypeEvm,
				Evm: &common.EvmUpstreamConfig{
					HeadLagToleranceBlocks: tolerance,
					BlockAvailability:      ba,
				},
			},
			logger:         &zerolog.Logger{},
			evmStatePoller: &mockEvmStatePollerEnhanced{latestBlock: 1000, finalizedBlock: 990},
		}
	}
	pruned := func() *common.EvmBlockAvailabilityConfig {
		return &common.EvmBlockAvailabilityConfig{
			Lower: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: n(500)},
			Upper: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: n(0)},
			Methods: []*common.EvmMethodBlockAvailabilityConfig{
				{MatchMethod: "eth_getBalance|eth_call", Lower: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: n(10)}},
				{MatchMethod: "eth_getLogs", Lower: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: n(50)}},
			},
		}
	}
	ctx := context.Background()
	can := func(u *Upstream, method string, block int64) bool {
		ok, err := u.EvmAssertBlockAvailability(ctx, method, common.AvailbilityConfidenceBlockHead, false, block)
		assert.NoError(t, err)
		return ok
	}

	t.Run("EachMethodItsOwnLowerBound", func(t *testing.T) {
		u := newUpstream(pruned(), 0)
		assert.True(t, can(u, "eth_getBalance", 995), "inside the state window")
		assert.False(t, can(u, "eth_getBalance", 980), "below the state window")
		assert.True(t, can(u, "eth_getLogs", 980), "inside the receipts window")
		assert.False(t, can(u, "eth_getLogs", 940), "below the receipts window")
		assert.True(t, can(u, "eth_getBlockByNumber", 600), "unmatched: the top-level window")
		assert.False(t, can(u, "eth_getBlockByNumber", 400))
	})

	t.Run("UpstreamWideReadersKeepTopLevel", func(t *testing.T) {
		u := newUpstream(pruned(), 0)
		lo, hi := u.EvmBlockAvailabilityBounds()
		assert.EqualValues(t, 500, lo)
		assert.EqualValues(t, 1000, hi)
		lo, hi = u.EvmBlockAvailabilityBoundsFor("eth_getLogs")
		assert.EqualValues(t, 950, lo)
		assert.EqualValues(t, 1000, hi, "the entry leaves upper out: top-level upper")
		lo, _ = u.EvmBlockAvailabilityBoundsFor("")
		assert.EqualValues(t, 500, lo)
	})

	// headLagToleranceBlocks widens a latestBlockMinus upper bound in the gate
	// for per-method bounds as for the top level; the vote keeps head-N.
	t.Run("HeadLagToleranceAppliesToMethodUpper", func(t *testing.T) {
		ba := pruned()
		ba.Methods = append(ba.Methods, &common.EvmMethodBlockAvailabilityConfig{
			MatchMethod: "trace_block", Upper: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: n(5)},
		})
		u := newUpstream(ba, 2)
		_, hi := u.EvmBlockAvailabilityBoundsFor("trace_block")
		assert.EqualValues(t, 997, hi)
		assert.True(t, can(u, "trace_block", 997))
		assert.False(t, can(u, "trace_block", 998))
		assert.EqualValues(t, int64(1000), u.EvmEffectiveLatestBlock(), "the vote reads the top-level upper")
	})

	t.Run("MethodsOnlyLeavesOtherMethodsUnbounded", func(t *testing.T) {
		u := newUpstream(&common.EvmBlockAvailabilityConfig{Methods: pruned().Methods}, 0)
		lo, hi := u.EvmBlockAvailabilityBounds()
		assert.EqualValues(t, int64(math.MinInt64), lo)
		assert.EqualValues(t, int64(math.MaxInt64), hi)
		assert.False(t, can(u, "eth_call", 980))
		assert.True(t, can(u, "eth_getBlockByNumber", 1))
	})

	t.Run("InvalidMethodRangeFailsOpen", func(t *testing.T) {
		ba := pruned()
		ba.Methods = []*common.EvmMethodBlockAvailabilityConfig{
			{MatchMethod: "eth_call", Lower: &common.EvmAvailabilityBoundConfig{ExactBlock: n(2000)}},
		}
		u := newUpstream(ba, 0)
		lo, hi := u.EvmBlockAvailabilityBoundsFor("eth_call")
		assert.EqualValues(t, int64(math.MinInt64), lo)
		assert.EqualValues(t, int64(math.MaxInt64), hi)
	})
}
