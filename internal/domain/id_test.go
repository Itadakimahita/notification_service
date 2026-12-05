package domain

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNotificationID(t *testing.T) {
	require.Equal(t, NotificationID("p", "k"), NotificationID("p", "k"))
	require.NotEqual(t, NotificationID("p", "k"), NotificationID("q", "k"))
	require.Equal(t, uuid.Version(5), uuid.MustParse(NotificationID("p", "k")).Version())
	require.Equal(t, uuid.Version(7), uuid.MustParse(NotificationID("p", "")).Version())
	require.NotEqual(t, NotificationID("p", ""), NotificationID("p", ""))
}
