package consensus

import (
	"math/big"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/assert"
)

// The empty-outside-retention waiver reads an abstainer's lower bound for
// the request's method (blockAvailability.methods): a pruned node's empty
// eth_getLogs below its receipts window is proven outside retention, one
// inside it contradicts the waiver, even when the top-level bound says
// otherwise.
func TestAvailabilityBoundProofState_MethodBounds(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	up := common.NewFakeUpstream("pruned",
		common.WithEvmStatePoller(common.NewFakeEvmStatePoller(1000, 990)),
		common.WithEvmBlockAvailability(&common.EvmBlockAvailabilityConfig{
			Lower: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: n(10)},
			Methods: []*common.EvmMethodBlockAvailabilityConfig{
				{MatchMethod: "eth_getLogs", Lower: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: n(500)}},
			},
		}),
	)
	ev := common.HistoryEvidenceOfNetworkId("evm:1")
	if !assert.NotNil(t, ev) {
		return
	}
	empties := []*execResult{{Upstream: up, CachedResponseType: ResponseTypeEmpty}}

	// Block 900: inside the logs window (>= 500), below the top-level one (990).
	proves, contradicts := availabilityBoundProofState(ev, "eth_getLogs", empties, big.NewInt(900))
	assert.False(t, proves)
	assert.True(t, contradicts, "the node owes logs for block 900")
	proves, contradicts = availabilityBoundProofState(ev, "eth_getBalance", empties, big.NewInt(900))
	assert.True(t, proves, "it owes no state for block 900")
	assert.False(t, contradicts)
	proves, _ = availabilityBoundProofState(ev, "eth_getLogs", empties, big.NewInt(400))
	assert.True(t, proves)
}
