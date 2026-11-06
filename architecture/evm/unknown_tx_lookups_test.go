package evm

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestTxCooldowns(t *testing.T) {
	c := &txCooldowns{last: map[string]time.Time{}}
	now := time.Now()
	assert.False(t, c.blocked("a", time.Minute, now))
	c.mark("a", time.Minute, now)
	assert.True(t, c.blocked("a", time.Minute, now.Add(59*time.Second)))
	assert.False(t, c.blocked("a", time.Minute, now.Add(61*time.Second)))
	assert.False(t, c.blocked("b", time.Minute, now), "per key")
}
