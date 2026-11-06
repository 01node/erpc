package evm

import (
	"context"
	"sync"
	"time"

	"github.com/erpc/erpc/common"
)

// 01node: evm.escalateUnknownTxLookups. A null by-hash lookup the answering
// upstream can't explain (its transaction index may be pruned) escalates to
// the fallback tier, at most once per hash per cooldown. A hash is put on
// cooldown only when the fallback tier didn't know it either, so a client
// polling a pending or nonexistent transaction costs at most one fallback
// request per cooldown, while an old transaction escalates every time.
// Receipts take this path only with evm.probeNullReceipts on (the probe tells
// unknown from pending).

func unknownTxCooldown(n common.Network) time.Duration {
	if n == nil || n.Config() == nil || n.Config().Evm == nil || !n.Config().Failover.Enabled() {
		return 0
	}
	return n.Config().Evm.EscalateUnknownTxLookups.Duration()
}

func unknownTxKey(n common.Network, method, hash string) string {
	return n.Id() + " " + method + " " + hash
}

// escalateUnknownTxLookup returns missing data for an unknown by-hash lookup
// when it may escalate, else nil (the null stays the answer).
func escalateUnknownTxLookup(n common.Network, u common.Upstream, method, hash string) error {
	cooldown := unknownTxCooldown(n)
	if cooldown <= 0 || unknownTxLookups.blocked(unknownTxKey(n, method, hash), cooldown, time.Now()) {
		return nil
	}
	return common.NewErrEndpointMissingData(
		common.NewErrJsonRpcExceptionInternal(
			0,
			common.JsonRpcErrorMissingData,
			"upstream doesn't know the transaction",
			nil,
			map[string]interface{}{"method": method, "transactionHash": hash},
		),
		u,
	)
}

func upstreamPostForward_eth_getTransactionByHash(
	ctx context.Context,
	n common.Network,
	u common.Upstream,
	rq *common.NormalizedRequest,
	rs *common.NormalizedResponse,
) (*common.NormalizedResponse, error) {
	if rs == nil || rs.IsObjectNull() || !rs.IsResultEmptyish() || common.IsConsensusSlot(ctx) {
		return rs, nil
	}
	hash := txHashParam(ctx, rq)
	if hash == "" {
		return rs, nil
	}
	return rs, escalateUnknownTxLookup(n, u, "eth_getTransactionByHash", hash)
}

// networkPostForward_markUnknownTxLookup starts a hash's cooldown when the
// request escalated and still ended empty.
func networkPostForward_markUnknownTxLookup(ctx context.Context, n common.Network, rq *common.NormalizedRequest, method string, nr *common.NormalizedResponse, re error) {
	cooldown := unknownTxCooldown(n)
	if cooldown <= 0 || re != nil || nr == nil || !nr.IsResultEmptyish() || !rq.EscalatedToFallbacks() {
		return
	}
	if hash := txHashParam(ctx, rq); hash != "" {
		unknownTxLookups.mark(unknownTxKey(n, method, hash), cooldown, time.Now())
	}
}

type txCooldowns struct {
	mu   sync.Mutex
	last map[string]time.Time
}

var unknownTxLookups = &txCooldowns{last: map[string]time.Time{}}

const txCooldownsMax = 100_000

// blocked reports whether key was marked within the cooldown.
func (c *txCooldowns) blocked(key string, cooldown time.Duration, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.last[key]
	return ok && now.Sub(t) < cooldown
}

// mark starts key's cooldown.
func (c *txCooldowns) mark(key string, cooldown time.Duration, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.last) >= txCooldownsMax {
		for k, t := range c.last {
			if now.Sub(t) >= cooldown {
				delete(c.last, k)
			}
		}
		if len(c.last) >= txCooldownsMax {
			c.last = map[string]time.Time{}
		}
	}
	c.last[key] = now
}

// ResetUnknownTxLookupsForTest forgets every cooldown.
func ResetUnknownTxLookupsForTest() {
	unknownTxLookups = &txCooldowns{last: map[string]time.Time{}}
}
