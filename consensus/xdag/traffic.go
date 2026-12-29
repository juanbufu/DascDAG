package xdag

import (
	"log/slog"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

type trafficKey struct {
	kind string
	dest nodetopo.NodeInfo
}

type trafficDiagnostics struct {
	byDestination                                                          map[trafficKey]int64
	second                                                                 int64
	windowBytes                                                            int64
	peakBytes                                                              int64
	forwardCopies, forwardSaved, forwardUnknown                            int64
	forwardSeen                                                            map[[32]byte]struct{}
	gossipRepeats, gossipRepeatRefs, missingRepeatBlocks, missingRepeatTxs int64
	replySlots, replyUnused, replyInvalid                                  int64
	txRespSaved, txRespDedupSkipped                                        int64
}

func (d *trafficDiagnostics) add(second int64, kind string, size int64, dests []nodetopo.NodeInfo) {
	for _, dest := range dests {
		d.byDestination[trafficKey{kind, dest}] += size
	}

	if second != d.second {
		d.second = second
		d.windowBytes = 0
	}

	d.windowBytes += size * int64(len(dests))
	d.peakBytes = max(d.peakBytes, d.windowBytes)
}

func (d *trafficDiagnostics) log(outbox *outboxes, cross *crossState) {
	for key, bytes := range d.byDestination {
		slog.Info("dual-layer payload by destination", "kind", key.kind,
			"dest shard", key.dest.ShardID, "dest node", key.dest.NodeID, "bytes", bytes)
	}

	var blockedMs int64

	if outbox != nil {
		outbox.mu.Lock()
		blockedMs = outbox.blocked.Milliseconds()
		outbox.mu.Unlock()
	}

	slog.Info("dag receive coverage", "ingress copies", d.forwardCopies, "ingress unique", len(d.forwardSeen), "ingress unknown", d.forwardUnknown,
		"forward gob bytes saved", d.forwardSaved, "txresp gob bytes saved", d.txRespSaved, "txresp dedup skipped", d.txRespDedupSkipped,
		"repeated gossip blocks", d.gossipRepeats, "repeated gossip refs", d.gossipRepeatRefs,
		"repeated parent blocks", d.missingRepeatBlocks, "repeated parent txs", d.missingRepeatTxs,
		"reply slots", d.replySlots, "unused reply slots", d.replyUnused, "invalid reply slots", d.replyInvalid)

	slog.Info("dual-layer traffic diagnostic", "peak payload bytes per second", d.peakBytes,
		"producer blocked ms", blockedMs, "scheduled batch attempts", cross.fetchAttempts,
		"scheduled batch retries", cross.fetchRetries, "fetched batches", cross.fetchedBatches)
}
