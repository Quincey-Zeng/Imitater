package election

import (
	"testing"

	"github.com/gitferry/bamboo/identity"
	"github.com/gitferry/bamboo/types"
	"github.com/stretchr/testify/require"
)

func TestRotation_IsLeader(t *testing.T) {
	elect := NewRotation(4)
	leaderID := elect.FindLeaderFor(1)
	require.True(t, elect.IsLeader(leaderID, 1))

	leaderID = elect.FindLeaderFor(4)
	require.Equal(t, identity.NodeID("3"), leaderID)

	leaderID = elect.FindLeaderFor(3)
	require.True(t, elect.IsLeader(leaderID, 3))
}

func TestRotation_LeaderList(t *testing.T) {
	elect := NewRotation(4)

	for i := 1; i <= 10000; i++ {
		leaderID := elect.FindLeaderFor(types.View(i))
		require.GreaterOrEqual(t, leaderID.Node(), 1)
		require.LessOrEqual(t, leaderID.Node(), 4)
		require.True(t, elect.IsLeader(leaderID, types.View(i)))
	}
}
