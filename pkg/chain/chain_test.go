package chain

import (
	"context"
	"math/big"
	"os"
	"path"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/storage/trie"
)

const (
	chainStorageTestDir = "chain-test"
	bitsetTestLen       = 1 << 10
)

var (
	testMiner     = generateAccountAddr("fake miner")
	testSender    = generateAccountAddr("fake sender    00000")
	testRecipient = generateAccountAddr("fake recipient 11111")
	testTxs       = []transaction.Transaction{
		*transaction.NewTransaction(testSender, testRecipient, big.NewInt(100), big.NewInt(0), 0, time.Now()),
	}
)

func TestChain(t *testing.T) {
	cfg := getTestConfig()
	// Create the test dir.
	err := os.MkdirAll(cfg.BoltCfg.FilePathDir, os.ModePerm)
	require.NoError(t, err)

	t.Cleanup(func() { clearChainStorage() })

	// Create a blockchain.
	bc, err := NewChain(getTestConfig(), config.LocalParams{ShardID: 0})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, bc.Close())
	}()

	b1 := generateBlockButNotAdd(t, bc)

	// Add this block to the chain.
	validateAndAddBlock(t, bc, b1)

	// The test to generate and add a migration block
	addMigrationBlockAndCheck(t, bc)

	// The test to get blocks by the given beginHeight
	fetchBlocksCheck(t, bc)
}

func clearChainStorage() {
	_ = os.RemoveAll(chainStorageTestDir)
}

func generateAccountAddr(s string) account.Address {
	var addr account.Address
	copy(addr[:], s)
	return addr
}

func getTestConfig() config.BlockchainCfg {
	return config.BlockchainCfg{
		SystemCfg: config.SystemCfg{
			ShardNum: 4,
		},
		BloomFilterCfg: config.BloomFilterCfg{
			BitsetLen: bitsetTestLen,
		},
		StorageCfg: config.StorageCfg{
			BlockStorageType: "bolt",
			TrieStorageType:  "eth_level",
			BoltCfg: config.BoltCfg{
				FilePathDir: path.Join(chainStorageTestDir, "bolt"),
			},
			EthStorageCfg: config.EthStorageCfg{
				IsMemoryDB: true, // memory db for testing
			},
		},
	}
}

func generateBlockButNotAdd(t *testing.T, bc *Chain) *block.Block {
	ctx := context.Background()

	headerBeforeGeneration := bc.GetCurHeader()
	expectedParentHash, err := headerBeforeGeneration.Hash()
	require.NoError(t, err)

	// Generate a block but not add it.
	b, err := bc.GenerateBlock(ctx, testMiner, block.TxBlockType, block.Body{TxList: testTxs}, block.MigrationOpt{})
	require.NoError(t, err)

	headerAfterGeneration := bc.GetCurHeader()
	// The blockchain's 'curHeader' will not be modified after generating a block.
	require.Equal(t, headerBeforeGeneration, headerAfterGeneration)

	encodedHeaderBeforeGen, _ := headerBeforeGeneration.Encode()
	encodedHeaderAfterGen, _ := headerAfterGeneration.Encode()
	// Block header in the blockchain is equal in bytes.
	require.Equal(t, encodedHeaderBeforeGen, encodedHeaderAfterGen)

	// The block's parent hash should be equal to expectedParentHash.
	require.Equal(t, expectedParentHash, b.ParentBlockHash)
	return b
}

func validateAndAddBlock(t *testing.T, bc *Chain, b *block.Block) {
	ctx := context.Background()
	err := bc.ValidateBlock(ctx, b)
	require.NoError(t, err)
	err = bc.AddBlock(ctx, b)
	require.NoError(t, err)
}

func addMigrationBlockAndCheck(t *testing.T, bc *Chain) {
	ctx := context.Background()
	const testLoc = 0

	oldHeaderHash, err := bc.GetCurHeader().Hash()
	require.NoError(t, err)

	// Generate a migration block.
	migratedB, err := bc.GenerateBlock(ctx, testMiner, block.MigrationBlockType, block.Body{},
		block.MigrationOpt{
			MigratedAddrs:  []account.Address{testSender},
			MigratedStates: []account.State{*account.NewState(testSender, testLoc)},
		},
	)
	require.NoError(t, err)

	// Check the parent hash of this migration block.
	require.Equal(t, oldHeaderHash, migratedB.ParentBlockHash)

	// Add this block to the chain.
	err = bc.AddBlock(ctx, migratedB)
	require.NoError(t, err)

	// Get the states of the test account: the state should be equal to the expect one.
	as, err := bc.GetAccountStates(ctx, []account.Address{testSender})
	require.NoError(t, err)
	require.Len(t, as, 1)
	require.Equal(t, *account.NewState(testSender, testLoc), *as[0])
}

func fetchBlocksCheck(t *testing.T, bc *Chain) {
	ctx := context.Background()
	require.Equal(t, uint64(3), bc.GetCurHeader().Number)
	blocks, err := bc.GetBlocksAfterHeight(ctx, -1)
	require.Error(t, err)

	blocks, err = bc.GetBlocksAfterHeight(ctx, 2)
	require.NoError(t, err)
	require.Len(t, blocks, 2)
}

// Every state execution fetches transaction locations once before applying its body.
type countedLocationTrie struct {
	trie.Store
	executions int
}

func (s *countedLocationTrie) MGetValsByKeys(ctx context.Context, keys [][]byte) ([][]byte, error) {
	s.executions++
	return s.Store.MGetValsByKeys(ctx, keys)
}

func TestRelayCommitExecutionAndRoots(t *testing.T) {
	for _, scheme := range []string{config.CLPARelayConsensus, config.ShardCutterFTLConsensus} {
		t.Run(scheme, func(t *testing.T) {
			ctx := t.Context()
			cfg := getTestConfig()
			cfg.ConsensusType, cfg.ShardNum, cfg.BoltCfg.FilePathDir = scheme, 1, t.TempDir()
			c, err := NewChain(cfg, config.LocalParams{})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			loc := &countedLocationTrie{Store: c.s.LocStorage}
			c.s.LocStorage = loc
			b, err := c.GenerateBlock(ctx, testMiner, block.TxBlockType, block.Body{TxList: testTxs}, block.MigrationOpt{})
			require.NoError(t, err)
			require.Equal(t, 1, loc.executions, "shared leader proposal preview")
			loc.executions = 0
			require.NoError(t, c.ValidateBlock(ctx, b))
			require.NoError(t, c.ValidateNextBlock(b))
			require.Zero(t, loc.executions, "pre-vote validation")
			require.NoError(t, c.AddBlock(ctx, b))
			require.Equal(t, 1, loc.executions, "commit execution")
			committed := c.GetCurHeader()
			require.Equal(t, b.StateRoot, committed.StateRoot)
			require.Equal(t, b.LocationRoot, committed.LocationRoot)

			migrationType := uint8(block.MigrationBlockType)
			if scheme == config.ShardCutterFTLConsensus {
				migrationType = block.FTLAnnounceBlockType
			}
			next, err := c.GenerateBlock(ctx, testMiner, migrationType, block.Body{}, block.MigrationOpt{
				MigratedAddrs:  []account.Address{testRecipient},
				MigratedStates: []account.State{*account.NewState(testRecipient, 0)},
			})
			require.NoError(t, err)
			require.NotEqual(t, committed.LocationRoot, next.LocationRoot)
			bad := *next
			bad.StateRoot = make([]byte, 32)
			require.ErrorContains(t, c.AddBlock(ctx, &bad), "state root mismatch")
			bad = *next
			bad.LocationRoot = make([]byte, 32)
			require.ErrorContains(t, c.AddBlock(ctx, &bad), "location root mismatch")
			require.Equal(t, committed, c.GetCurHeader())
			locRoot, err := loc.GetCurrentRoot(ctx)
			require.NoError(t, err)
			require.Equal(t, committed.LocationRoot, locRoot)
			require.NoError(t, c.AddBlock(ctx, next), "retry against the original parent")
			blocks, err := c.GetCatchupBatch(ctx, int64(b.Number), 1)
			require.NoError(t, err)
			require.Len(t, blocks, 1)
			require.Equal(t, b.Number, blocks[0].Number)
		})
	}
}

func TestCommitBlockOnceSingleExecution(t *testing.T) {
	ctx := t.Context()

	cfgA := getTestConfig()
	cfgA.ConsensusType, cfgA.ShardNum, cfgA.BoltCfg.FilePathDir = config.ShardedDAGBFTConsensus, 1, t.TempDir()
	cOnce, err := NewChain(cfgA, config.LocalParams{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cOnce.Close()) })

	cfgB := getTestConfig()
	cfgB.ConsensusType, cfgB.ShardNum, cfgB.BoltCfg.FilePathDir = config.StaticRelayConsensus, 1, t.TempDir()
	cRef, err := NewChain(cfgB, config.LocalParams{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cRef.Close()) })

	locOnce := &countedLocationTrie{Store: cOnce.s.LocStorage}
	cOnce.s.LocStorage = locOnce

	before := cOnce.TrieExecutionCount()
	ts := time.Unix(1_700_000_000, 0)
	bOnce, err := cOnce.CommitBlockOnce(ctx, testMiner, block.TxBlockType, ts, block.Body{TxList: testTxs}, block.MigrationOpt{})
	require.NoError(t, err)
	require.Equal(t, 1, locOnce.executions, "CommitBlockOnce must touch location trie once (no preview)")
	require.Equal(t, before+1, cOnce.TrieExecutionCount(), "CommitBlockOnce must execute trie exactly once")

	bRef, err := cRef.GenerateBlock(ctx, testMiner, block.TxBlockType, block.Body{TxList: testTxs}, block.MigrationOpt{})
	require.NoError(t, err)
	require.NoError(t, cRef.AddBlock(ctx, bRef))

	require.Equal(t, bRef.StateRoot, bOnce.StateRoot)
	require.Equal(t, bRef.LocationRoot, bOnce.LocationRoot)
	require.Equal(t, bOnce.StateRoot, cOnce.GetCurHeader().StateRoot)
}
