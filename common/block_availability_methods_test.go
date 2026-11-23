package common

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

// blockAvailability.methods gives the methods an entry matches their own
// bounds. Unmatched methods, and "" (an upstream-wide reader), get the
// top-level bounds.
func TestEvmBlockAvailability_ForMethod(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	top := &EvmAvailabilityBoundConfig{LatestBlockMinus: n(1000)}
	logs := &EvmAvailabilityBoundConfig{LatestBlockMinus: n(500)}
	up := &EvmAvailabilityBoundConfig{LatestBlockMinus: n(0)}
	c := &EvmBlockAvailabilityConfig{Lower: top, Upper: up, Methods: []*EvmMethodBlockAvailabilityConfig{
		{MatchMethod: "eth_getLogs|eth_getBlockReceipts", Lower: logs},
		{MatchMethod: "eth_getLogs", Lower: top}, // shadowed: the first match wins
	}}

	lo, hi := c.ForMethod("eth_getLogs")
	assert.Same(t, logs, lo)
	assert.Same(t, up, hi, "a side the entry leaves out keeps the top-level one")
	lo, _ = c.ForMethod("eth_getBlockReceipts")
	assert.Same(t, logs, lo)
	lo, hi = c.ForMethod("eth_call")
	assert.Same(t, top, lo, "unmatched methods get the top-level bounds")
	assert.Same(t, up, hi)
	lo, _ = c.ForMethod("")
	assert.Same(t, top, lo)

	var nilCfg *EvmBlockAvailabilityConfig
	lo, hi = nilCfg.ForMethod("eth_getLogs")
	assert.Nil(t, lo)
	assert.Nil(t, hi)

	// No methods list: every method gets the top-level bounds.
	plain := &EvmBlockAvailabilityConfig{Lower: top}
	lo, hi = plain.ForMethod("eth_getLogs")
	assert.Same(t, top, lo)
	assert.Nil(t, hi)
}

func TestEvmBlockAvailability_MethodsCopy(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	c := &EvmBlockAvailabilityConfig{Methods: []*EvmMethodBlockAvailabilityConfig{
		{MatchMethod: "eth_getLogs", Lower: &EvmAvailabilityBoundConfig{LatestBlockMinus: n(500)}},
	}}
	cp := c.Copy()
	require.Len(t, cp.Methods, 1)
	assert.NotSame(t, c.Methods[0], cp.Methods[0])
	assert.NotSame(t, c.Methods[0].Lower, cp.Methods[0].Lower)
	*cp.Methods[0].Lower.LatestBlockMinus = 1
	assert.EqualValues(t, 500, *c.Methods[0].Lower.LatestBlockMinus, "copies never alias")
	assert.Nil(t, cp.Methods[0].Upper)

	// Inherited from upstreamDefaults: deep-copied, so per-upstream bounds
	// never share a pointer.
	e := &EvmUpstreamConfig{ChainId: 1}
	defs := &EvmUpstreamConfig{BlockAvailability: c}
	require.NoError(t, e.SetDefaults(defs))
	require.Len(t, e.BlockAvailability.Methods, 1)
	assert.NotSame(t, c.Methods[0].Lower, e.BlockAvailability.Methods[0].Lower)
}

func TestEvmBlockAvailability_MethodsValidate(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	ok := &EvmBlockAvailabilityConfig{Methods: []*EvmMethodBlockAvailabilityConfig{
		{MatchMethod: "eth_getLogs", Lower: &EvmAvailabilityBoundConfig{LatestBlockMinus: n(500)}},
		{MatchMethod: "eth_call|debug_trace*", Lower: &EvmAvailabilityBoundConfig{ExactBlock: n(10)},
			Upper: &EvmAvailabilityBoundConfig{LatestBlockMinus: n(0)}},
	}}
	require.NoError(t, ok.Validate())

	cases := []struct {
		name string
		m    *EvmMethodBlockAvailabilityConfig
		want string
	}{
		{"nil entry", nil, "upstream.*.evm.blockAvailability.methods[0].matchMethod is required"},
		{"no matchMethod", &EvmMethodBlockAvailabilityConfig{Lower: &EvmAvailabilityBoundConfig{LatestBlockMinus: n(1)}},
			"upstream.*.evm.blockAvailability.methods[0].matchMethod is required"},
		{"no bound", &EvmMethodBlockAvailabilityConfig{MatchMethod: "eth_getLogs"},
			"upstream.*.evm.blockAvailability.methods[0] needs lower or upper"},
		{"earliestBlockPlus", &EvmMethodBlockAvailabilityConfig{MatchMethod: "eth_getLogs",
			Lower: &EvmAvailabilityBoundConfig{EarliestBlockPlus: n(0), Probe: EvmProbeEventLogs}},
			"upstream.*.evm.blockAvailability.methods[0].lower takes exactBlock or latestBlockMinus only"},
		{"probe on latestBlockMinus", &EvmMethodBlockAvailabilityConfig{MatchMethod: "eth_getLogs",
			Upper: &EvmAvailabilityBoundConfig{LatestBlockMinus: n(0), Probe: EvmProbeBlockHeader}},
			"upstream.*.evm.blockAvailability.methods[0].upper takes exactBlock or latestBlockMinus only"},
		{"two kinds", &EvmMethodBlockAvailabilityConfig{MatchMethod: "eth_getLogs",
			Lower: &EvmAvailabilityBoundConfig{LatestBlockMinus: n(1), ExactBlock: n(1)}},
			"upstream.*.evm.blockAvailability.methods[0].lower is invalid"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := &EvmBlockAvailabilityConfig{Methods: []*EvmMethodBlockAvailabilityConfig{tc.m}}
			assert.ErrorContains(t, c.Validate(), tc.want)
		})
	}
}

// The shape a config generator writes for a pruned full node: the blocks
// window at the top level, the state and receipts windows per method.
func TestEvmBlockAvailability_MethodsYaml(t *testing.T) {
	src := `
id: full-1
endpoint: http://rpc1.localhost
evm:
  chainId: 1
  blockAvailability:
    lower: { latestBlockMinus: 41000000 }
    methods:
      - { matchMethod: "eth_call|eth_getBalance|debug_trace*", lower: { latestBlockMinus: 10000 } }
      - { matchMethod: "eth_getLogs|eth_getBlockReceipts", lower: { latestBlockMinus: 41000 } }
`
	var u UpstreamConfig
	require.NoError(t, yaml.Unmarshal([]byte(src), &u))
	require.NotNil(t, u.Evm.BlockAvailability)
	require.Len(t, u.Evm.BlockAvailability.Methods, 2)
	require.NoError(t, u.Evm.BlockAvailability.Validate())
	lo, _ := u.Evm.BlockAvailability.ForMethod("debug_traceTransaction")
	assert.EqualValues(t, 10000, *lo.LatestBlockMinus)
	lo, _ = u.Evm.BlockAvailability.ForMethod("eth_getBlockReceipts")
	assert.EqualValues(t, 41000, *lo.LatestBlockMinus)
	lo, _ = u.Evm.BlockAvailability.ForMethod("eth_getBlockByNumber")
	assert.EqualValues(t, 41000000, *lo.LatestBlockMinus)

	// A methods list alone keeps the NodeType-derived default out: the
	// upstream declared its own window.
	require.NoError(t, u.Evm.SetDefaults(nil))
	assert.EqualValues(t, 41000000, *u.Evm.BlockAvailability.Lower.LatestBlockMinus)
}

func TestFakeUpstream_BlockAvailabilityBoundsFor(t *testing.T) {
	n := func(v int64) *int64 { return &v }
	u := NewFakeUpstream("f1",
		WithEvmStatePoller(NewFakeEvmStatePoller(1000, 990)),
		WithEvmBlockAvailability(&EvmBlockAvailabilityConfig{
			Methods: []*EvmMethodBlockAvailabilityConfig{
				{MatchMethod: "eth_getBalance", Lower: &EvmAvailabilityBoundConfig{LatestBlockMinus: n(10)}},
			},
		}),
	).(EvmUpstream)
	lo, hi := EvmBlockAvailabilityBoundsFor(u, "eth_getBalance")
	assert.EqualValues(t, 990, lo)
	assert.EqualValues(t, int64(math.MaxInt64), hi)
	lo, _ = EvmBlockAvailabilityBoundsFor(u, "eth_getLogs")
	assert.EqualValues(t, int64(math.MinInt64), lo, "no top-level bound: unmatched methods stay unbounded")
	lo, _ = u.EvmBlockAvailabilityBounds()
	assert.EqualValues(t, int64(math.MinInt64), lo)
}
