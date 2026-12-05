package worker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestJitteredStaysInTierAndSpreads(t *testing.T) {
	d := 30 * time.Second
	seen := map[time.Duration]bool{}
	for range 10000 {
		got := jittered(d)
		require.GreaterOrEqual(t, got, d/2)
		require.Less(t, got, d)
		seen[got] = true
	}
	require.Greater(t, len(seen), 100)
}
