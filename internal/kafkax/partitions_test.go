package kafkax

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestTrackerMarksOnlyContiguousPrefix(t *testing.T) {
	recs := []*kgo.Record{{Offset: 1}, {Offset: 2}, {Offset: 3}}
	tr := newTracker(recs)
	require.Nil(t, tr.complete(2), "offset 3 done first must not mark anything")
	got := tr.complete(0)
	require.NotNil(t, got)
	require.Equal(t, int64(1), got.Offset)
	got = tr.complete(1)
	require.NotNil(t, got)
	require.Equal(t, int64(3), got.Offset)
}
