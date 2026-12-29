package xdag

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

func TestTrafficDiagnostics(t *testing.T) {
	first := nodetopo.NodeInfo{ShardID: 1, NodeID: 2}
	second := nodetopo.NodeInfo{ShardID: 2, NodeID: 3}
	d := trafficDiagnostics{byDestination: make(map[trafficKey]int64)}

	d.add(10, "CrossReportInitial", 40, []nodetopo.NodeInfo{first, second})
	d.add(10, "CrossReportRepair", 30, []nodetopo.NodeInfo{second})
	d.add(11, "CrossReportRepair", 5, []nodetopo.NodeInfo{second})

	require.EqualValues(t, 110, d.peakBytes)
	require.EqualValues(t, 5, d.windowBytes)
	require.Equal(t, map[trafficKey]int64{
		{"CrossReportInitial", first}:  40,
		{"CrossReportInitial", second}: 40,
		{"CrossReportRepair", second}:  35,
	}, d.byDestination)
}
