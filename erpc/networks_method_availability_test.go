package erpc

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/erpc/erpc/common"
	"github.com/erpc/erpc/util"
	"github.com/h2non/gock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// blockAvailability.methods on a pruned full node: state for 10 blocks,
// receipts and logs for 50, blocks for 500. Each method is routed by its own
// window; the fallbacks serve what the primaries do not hold.
func TestNetwork_MethodBlockAvailability(t *testing.T) {
	const fbLog = `[{"address":"0x0000000000000000000000000000000000000001","topics":[],"data":"0x","blockNumber":"0x3a0","transactionHash":"0x00000000000000000000000000000000000000000000000000000000000000aa","transactionIndex":"0x0","blockHash":"0x00000000000000000000000000000000000000000000000000000000000000bb","logIndex":"0x0","removed":false}]`
	mocks := func() {
		for i, host := range []string{"rpc1.localhost", "rpc2.localhost", "rpc3.localhost", "rpc4.localhost"} {
			primary := i < 2
			logs := fbLog
			if primary {
				// A pruned node answers [] for logs it no longer keeps.
				logs = `[]`
			}
			gock.New("http://" + host).Post("").Persist().
				Filter(func(r *http.Request) bool { return strings.Contains(util.SafeReadBody(r), `"eth_getLogs"`) }).
				Reply(200).JSON([]byte(`{"jsonrpc":"2.0","id":1,"result":` + logs + `}`))
			gock.New("http://" + host).Post("").Persist().
				Filter(func(r *http.Request) bool { return strings.Contains(util.SafeReadBody(r), `"eth_getBalance"`) }).
				Reply(200).JSON([]byte(fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":"0x%d"}`, i+1)))
		}
	}
	pruned := func(withMethods bool, splitThreshold int64) func(cfgs []*common.UpstreamConfig) {
		return func(cfgs []*common.UpstreamConfig) {
			for _, c := range cfgs {
				if c.HasTag(common.TagTierFallback) {
					continue
				}
				c.Evm.BlockAvailability.Lower = &common.EvmAvailabilityBoundConfig{LatestBlockMinus: i64(500)}
				if withMethods {
					c.Evm.BlockAvailability.Methods = []*common.EvmMethodBlockAvailabilityConfig{
						{MatchMethod: "eth_call|eth_getBalance", Lower: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: i64(10)}},
						{MatchMethod: "eth_getLogs|eth_getBlockReceipts", Lower: &common.EvmAvailabilityBoundConfig{LatestBlockMinus: i64(50)}},
					}
				}
				c.Evm.GetLogsAutoSplittingRangeThreshold = splitThreshold
			}
		}
	}
	setup := func(t *testing.T, ctx context.Context, withMethods bool, splitThreshold int64) *Network {
		t.Cleanup(util.ResetGock)
		network, _, _ := setupFailoverFixture(t, ctx, failoverFixtureOpts{
			primaryLatest:  "0x3e8", // 1000
			fallbackLatest: "0x3e8",
			enableFailover: true,
			mocks:          mocks,
			configure:      pruned(withMethods, splitThreshold),
			network: func(cfg *common.NetworkConfig) {
				cfg.Evm.Integrity = &common.EvmIntegrityConfig{EnforceGetLogsBlockRange: util.BoolPtr(true)}
			},
		})
		return network
	}
	// forward returns the id of the upstream that answered and the result.
	forward := func(t *testing.T, network *Network, ctx context.Context, body string) (string, string) {
		t.Helper()
		req := common.NewNormalizedRequest([]byte(body))
		req.SetNetwork(network)
		resp, err := network.Forward(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
		defer resp.Release()
		jrr, err := resp.JsonRpcResponse()
		require.NoError(t, err)
		id := ""
		if u := resp.Upstream(); u != nil {
			id = u.Id()
		}
		return id, string(jrr.GetResultBytes())
	}
	balance := func(block string) string {
		return `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","` + block + `"]}`
	}
	logs := func(from, to string) string {
		return `{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"` + from + `","toBlock":"` + to + `"}]}`
	}
	isPrimary := func(id string) bool { return strings.HasPrefix(id, "primary") }
	isFallback := func(id string) bool { return strings.HasPrefix(id, "fallback") }

	t.Run("EachMethodRoutedByItsOwnWindow", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		network := setup(t, ctx, true, 0)

		id, _ := forward(t, network, ctx, balance("0x3e4")) // 996: inside both windows
		assert.True(t, isPrimary(id), "eth_getBalance inside the state window stays local, got %s", id)
		id, _ = forward(t, network, ctx, logs("0x3e4", "0x3e4"))
		assert.True(t, isPrimary(id), "eth_getLogs inside the receipts window stays local, got %s", id)

		id, _ = forward(t, network, ctx, balance("0x3c0")) // 960: below state (990), inside receipts (950)
		assert.True(t, isFallback(id), "eth_getBalance below the state window goes to a fallback, got %s", id)
		id, _ = forward(t, network, ctx, logs("0x3c0", "0x3c0"))
		assert.True(t, isPrimary(id), "eth_getLogs inside the receipts window stays local, got %s", id)
	})

	t.Run("PrunedEmptyLogsBelowReceiptsWindowNotServed", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		network := setup(t, ctx, true, 0)
		// 928: inside the top-level blocks window (500), below receipts (950).
		id, result := forward(t, network, ctx, logs("0x3a0", "0x3a0"))
		assert.True(t, isFallback(id), "eth_getLogs below the receipts window goes to a fallback, got %s", id)
		assert.NotEqual(t, "[]", result, "the pruned node's [] is never served")
		id, _ = forward(t, network, ctx, balance("0x3a0"))
		assert.True(t, isFallback(id), "eth_getBalance below the state window goes to a fallback, got %s", id)
	})

	// #1433 splits eth_getLogs per upstream: the range check that admits the
	// whole range to a splitting upstream reads the method's window.
	t.Run("PerUpstreamSplitUsesMethodWindow", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		network := setup(t, ctx, true, 10)
		id, _ := forward(t, network, ctx, logs("0x3c0", "0x3e0")) // 960..992, 33 blocks
		assert.True(t, isPrimary(id), "a split range inside the receipts window stays local, got %s", id)
		id, result := forward(t, network, ctx, logs("0x3a0", "0x3e0")) // 928..992
		assert.True(t, isFallback(id), "a split range reaching below the receipts window goes to a fallback, got %s", id)
		assert.NotEqual(t, "[]", result)
	})

	// No methods list: every method keeps the top-level window, as before.
	t.Run("NoMethodsKeepsTopLevelWindow", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		network := setup(t, ctx, false, 0)
		id, result := forward(t, network, ctx, logs("0x3a0", "0x3a0"))
		assert.True(t, isPrimary(id), "inside the top-level window: local, got %s", id)
		assert.Equal(t, "[]", result)
		id, _ = forward(t, network, ctx, balance("0x3a0"))
		assert.True(t, isPrimary(id), "inside the top-level window: local, got %s", id)
		id, _ = forward(t, network, ctx, balance("0x1f4")) // 500: the window's first block
		assert.True(t, isPrimary(id), "the bound is inclusive, got %s", id)
		id, _ = forward(t, network, ctx, balance("0x1f3")) // 499
		assert.True(t, isFallback(id), "below the top-level window goes to a fallback, got %s", id)
	})
}
