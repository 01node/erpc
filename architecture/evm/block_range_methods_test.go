package evm

import (
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/stretchr/testify/assert"
)

// The range check's head-margin reads the latestBlockMinus upper bound of
// the range's own method (blockAvailability.methods), not the top level's.
func TestUpperLatestMinus_PerMethod(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	up := common.NewFakeUpstream("f1", common.WithEvmBlockAvailability(&common.EvmBlockAvailabilityConfig{
		Upper: &common.EvmAvailabilityBoundConfig{ExactBlock: n(100)},
		Methods: []*common.EvmMethodBlockAvailabilityConfig{
			{MatchMethod: "eth_getLogs", Upper: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: n(5)}},
		},
	}))
	if m := upperLatestMinus(up, "eth_getLogs"); assert.NotNil(t, m) {
		assert.EqualValues(t, 5, *m)
	}
	assert.Nil(t, upperLatestMinus(up, "trace_filter"), "unmatched: the top-level exactBlock upper")
	assert.Nil(t, upperLatestMinus(up, ""))
}
