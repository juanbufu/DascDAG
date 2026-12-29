package message

import (
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
)

const (
	CLPARepartitionStartMessageType = "CLPARepartitionStart"
	AccountMigrationMessageType     = "AccountMigration"
	FTLMigrationMessageType         = "FTLMigration"
)

type CLPARepartitionStartMsg struct {
	Epoch       int64
	ModifiedMap map[account.Address]int
}

type AccountMigrationMsg struct {
	SrcShard, DestShard int64
	Epoch               int64
	AccountStates       map[account.Address]*account.State
}

// FTLMigrationMsg carries a committed source snapshot, install acknowledgement, or credit delta.
type FTLMigrationMsg struct {
	SrcShard, DestShard int64
	Epoch               uint64
	Phase               uint8
	States              []account.State
}
