package auth

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCheck(t *testing.T) {
	a := New(map[string]string{"k": "p"}, 0.001, 1)
	_, err := a.Check("k")
	require.ErrorIs(t, err, ErrBadKey)
	_, err = a.Check("ApiKey nope")
	require.ErrorIs(t, err, ErrBadKey)
	p, err := a.Check("ApiKey k")
	require.NoError(t, err)
	require.Equal(t, "p", p)
	_, err = a.Check("ApiKey k")
	require.ErrorIs(t, err, ErrQuota)
	require.Equal(t, "p", Producer(WithProducer(context.Background(), "p")))
}
