package csvsource

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const testdataPath = "testdata.csv"
const excludeContractTxs = true

func TestCSVSource_ReadTxs(t *testing.T) {
	cs, err := NewCSVSource(testdataPath, excludeContractTxs)
	require.NoError(t, err)

	txs, err := cs.ReadTxs(10)
	require.NoError(t, err)
	// only 5 data in this file
	require.Len(t, txs, 5)

	txs, err = cs.ReadTxs(10)
	require.Len(t, txs, 0)
}

func newCSVLine(from, to, callingFunc string) []string {
	line := make([]string, 18)
	line[3] = from
	line[4] = to
	line[6] = "0"
	line[7] = "0"
	line[8] = "1000"
	line[12] = callingFunc

	return line
}

func TestLine2TxCallData(t *testing.T) {
	const (
		from = "0x32be343b94f860124dc4fee278fdcbd38c102d88"
		to   = "0x104994f45d9d697ca104e5704a7b77d7fec3537c"
	)

	t.Run("EOA with calldata is excluded when excludeContractTxs is true", func(t *testing.T) {
		tx, err := line2Tx(newCSVLine(from, to, "0xa9059cbb"), 1, true)
		require.Error(t, err)
		require.Nil(t, tx)
	})

	t.Run("EOA with calldata is kept when excludeContractTxs is false", func(t *testing.T) {
		tx, err := line2Tx(newCSVLine(from, to, "0xa9059cbb"), 1, false)
		require.NoError(t, err)
		require.NotNil(t, tx)
		require.Equal(t, []byte{0xa9, 0x05, 0x9c, 0xbb}, tx.Data)
	})

	t.Run("pure transfers are kept", func(t *testing.T) {
		for _, cf := range []string{"", "0x", "0X", "none", "None", "NONE"} {
			for _, exclude := range []bool{true, false} {
				tx, err := line2Tx(newCSVLine(from, to, cf), 1, exclude)
				require.NoError(t, err, "callingFunction=%q exclude=%v", cf, exclude)
				require.NotNil(t, tx)
				require.Empty(t, tx.Data)
			}
		}
	})

	t.Run("contract-flagged rows are still excluded", func(t *testing.T) {
		line := newCSVLine(from, to, "")
		line[7] = "1"
		_, err := line2Tx(line, 1, true)
		require.Error(t, err)
	})

	t.Run("csv source drops EOA calldata rows only when excluding", func(t *testing.T) {
		header := strings.Repeat(",", 17)
		rows := []string{
			header,
			",,," + from + "," + to + ",,0,0,1000,,,,0xa9059cbb,,,,,",
			",,," + from + "," + to + ",,0,0,1000,,,,0x,,,,,",
			",,," + from + "," + to + ",,0,0,1000,,,,None,,,,,",
		}
		path := filepath.Join(t.TempDir(), "calldata.csv")
		require.NoError(t, os.WriteFile(path, []byte(strings.Join(rows, "\n")+"\n"), 0o600))

		for exclude, want := range map[bool]int{true: 2, false: 3} {
			cs, err := NewCSVSource(path, exclude)
			require.NoError(t, err)

			txs, err := cs.ReadTxs(10)
			require.NoError(t, err)
			require.Len(t, txs, want, "exclude=%v", exclude)
		}
	})
}
