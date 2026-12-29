package block

import (
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
)

// Body is the struct for transaction handling.
// FTL phase blocks can carry transactions and migration operations.
type Body struct {
	TxList []transaction.Transaction
}

// MigrationOpt is the struct for account migration.
// It carries account states or routing changes for the migration phase.
type MigrationOpt struct {
	MigratedAddrs  []account.Address // MigratedAddrs is the list of accounts to be migrated in this stage.
	MigratedStates []account.State   // MigratedStates is the list of account states corresponding to accounts in MigratedAddrs.
}
