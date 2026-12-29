package committee

import "github.com/HuangLab-SYSU/block-emulator-x/pkg/message"

// brokerBlockTxCount returns the number of transactions reported in a broker block info message.
func brokerBlockTxCount(b *message.BrokerBlockInfoMsg) int {
	inner, b1, b2, r1, r2 := b.Counts()

	return inner + b1 + b2 + r1 + r2
}

// leanCount3 returns inner + broker-1 + broker-2 txs (the CLPA broker stop rule).
func leanCount3(b *message.BrokerBlockInfoMsg) int {
	inner, b1, b2, _, _ := b.Counts()

	return inner + b1 + b2
}

// relayTxCount returns inner + relay-1 + relay-2 txs of a (possibly lean) relay block report.
func relayTxCount(b *message.RelayBlockInfoMsg) int {
	inner, r1, r2 := b.Counts()

	return inner + r1 + r2
}
