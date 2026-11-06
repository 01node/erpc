package erpc

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/erpc/erpc/architecture/evm"
	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 01node: with evm.escalateUnknownTxLookups a null by-hash lookup the
// primaries can't explain escalates once per hash per cooldown.
func TestNetwork_EscalateUnknownTxLookups(t *testing.T) {
	const fallbackReceipt = `{"transactionHash":"` + nullReceiptTxHash + `","blockNumber":"0x10","status":"0x1","logs":[]}`
	const fallbackTx = `{"hash":"` + nullReceiptTxHash + `","blockNumber":"0x10","blockHash":"0xabc"}`
	const pendingTx = `{"hash":"` + nullReceiptTxHash + `","blockNumber":null,"blockHash":null}`

	cases := []struct {
		name      string
		method    string
		primaryTx string // the primaries' eth_getTransactionByHash result
		escalates bool   // the first request reaches the fallback
	}{
		{name: "ReceiptOfUnknownTx", method: "eth_getTransactionReceipt", primaryTx: "null", escalates: true},
		{name: "ReceiptOfPendingTx", method: "eth_getTransactionReceipt", primaryTx: pendingTx, escalates: false},
		{name: "UnknownTx", method: "eth_getTransactionByHash", primaryTx: "null", escalates: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer util.ResetGock()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			evm.ResetUnknownTxLookupsForTest()

			calls := countCalls("eth_getTransactionReceipt", "eth_getTransactionByHash")
			defer gock.Observe(nil)
			network, _, _ := setupFailoverFixture(t, ctx, failoverFixtureOpts{
				primaryLatest:  "0x3e8",
				fallbackLatest: "0x3e8",
				enableFailover: true,
				mocks: func() {
					for _, h := range []string{"rpc1.localhost", "rpc2.localhost"} {
						mockCountedMethod(h, "eth_getTransactionReceipt", "null")
						mockCountedMethod(h, "eth_getTransactionByHash", tc.primaryTx)
					}
					for _, h := range []string{"rpc3.localhost", "rpc4.localhost"} {
						mockCountedMethod(h, "eth_getTransactionReceipt", fallbackReceipt)
						mockCountedMethod(h, "eth_getTransactionByHash", fallbackTx)
					}
				},
				configure: func(cfgs []*common.UpstreamConfig) {
					for _, c := range cfgs {
						if c.HasTag(common.TagTierFallback) {
							c.Routing = &common.UpstreamRoutingConfig{Probe: common.ProbeModeOff}
						}
					}
				},
				network: func(cfg *common.NetworkConfig) {
					cfg.Evm.EscalateUnknownTxLookups = common.Duration(time.Minute)
					cfg.Evm.ProbeNullReceipts = util.BoolPtr(true)
				},
			})
			fallback := func() int64 {
				return calls("rpc3.localhost", tc.method) + calls("rpc4.localhost", tc.method)
			}

			ask := func(id int) string {
				req := common.NewNormalizedRequest([]byte(fmt.Sprintf(
					`{"jsonrpc":"2.0","id":%d,"method":"%s","params":["%s"]}`, id, tc.method, nullReceiptTxHash)))
				req.SetNetwork(network)
				resp, err := network.Forward(ctx, req)
				// as PreparedProject.forwardWithHooks does after Network.Forward
				resp, err = evm.HandleNetworkPostForward(ctx, network, req, resp, err)
				require.NoError(t, err)
				require.NotNil(t, resp)
				defer resp.Release()
				jrr, err := resp.JsonRpcResponse()
				require.NoError(t, err)
				return jrr.GetResultString()
			}

			first := ask(1)
			if !tc.escalates {
				assert.Equal(t, "null", first)
				assert.EqualValues(t, 0, fallback(), "a pending transaction never escalates")
				return
			}
			assert.Contains(t, first, `"blockNumber":"0x10"`, "the fallback's answer")
			assert.EqualValues(t, 1, fallback())

			// The fallback had it, so the hash is not put on cooldown: asked
			// again (no cache in the test), it escalates again.
			assert.Contains(t, ask(2), `"blockNumber":"0x10"`)
			assert.EqualValues(t, 2, fallback(), "an answered hash keeps escalating")
		})
	}
}

// A hash the fallback tier doesn't know either (pending, nonexistent) is
// escalated at most once per cooldown.
func TestNetwork_EscalateUnknownTxLookups_Cooldown(t *testing.T) {
	defer util.ResetGock()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	evm.ResetUnknownTxLookupsForTest()

	calls := countCalls("eth_getTransactionReceipt", "eth_getTransactionByHash")
	defer gock.Observe(nil)
	network, _, _ := setupFailoverFixture(t, ctx, failoverFixtureOpts{
		primaryLatest:  "0x3e8",
		fallbackLatest: "0x3e8",
		enableFailover: true,
		mocks: func() {
			for _, h := range []string{"rpc1.localhost", "rpc2.localhost", "rpc3.localhost", "rpc4.localhost"} {
				mockCountedMethod(h, "eth_getTransactionByHash", "null")
			}
		},
		configure: func(cfgs []*common.UpstreamConfig) {
			for _, c := range cfgs {
				if c.HasTag(common.TagTierFallback) {
					c.Routing = &common.UpstreamRoutingConfig{Probe: common.ProbeModeOff}
				}
			}
		},
		network: func(cfg *common.NetworkConfig) {
			cfg.Evm.EscalateUnknownTxLookups = common.Duration(time.Minute)
			cfg.Evm.ProbeNullReceipts = util.BoolPtr(true)
		},
	})
	fallback := func() int64 {
		return calls("rpc3.localhost", "eth_getTransactionByHash") + calls("rpc4.localhost", "eth_getTransactionByHash")
	}
	var afterFirst int64
	for i := 1; i <= 3; i++ {
		req := common.NewNormalizedRequest([]byte(fmt.Sprintf(
			`{"jsonrpc":"2.0","id":%d,"method":"eth_getTransactionByHash","params":["%s"]}`, i, nullReceiptTxHash)))
		req.SetNetwork(network)
		resp, err := network.Forward(ctx, req)
		// as PreparedProject.forwardWithHooks does after Network.Forward
		resp, err = evm.HandleNetworkPostForward(ctx, network, req, resp, err)
		require.NoError(t, err)
		jrr, err := resp.JsonRpcResponse()
		require.NoError(t, err)
		assert.Equal(t, "null", jrr.GetResultString())
		resp.Release()
		if i == 1 {
			afterFirst = fallback()
		}
	}
	assert.Positive(t, afterFirst, "the first ask reached the fallback tier")
	assert.Equal(t, afterFirst, fallback(), "the next two, within the cooldown, did not")
}
