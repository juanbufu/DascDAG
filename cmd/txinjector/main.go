// Command txinjector is the per-host tx injector of local injection (system.inject_mode: local). It
// loads the same tx dataset as the supervisor, receives tx references (TxRefBatchMsg) from the
// supervisor, rebuilds the txs (verifying each against its hash prefix) and delivers them to the target
// node on its own host. It exits on the supervisor's stop message.
//
// Usage: txinjector -config config.yaml -ip_table ip_table.json -shard_id=2147483646 -node_id=<host>
package main

import (
	"bytes"
	"context"
	"encoding/gob"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/cmd/loadnetwork"
	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/logger"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/txsource/csvsource"
)

var configPath = flag.String("config", "config.yaml", "path to config file")

func main() {
	flag.Parse()

	lp, err := config.LoadLocalParams()
	if err != nil {
		log.Fatal(err)
	}

	if lp.ShardID != nodetopo.InjectorShardID {
		log.Fatalf("an injector runs with -shard_id=%d", nodetopo.InjectorShardID)
	}

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}

	if err = logger.InitLogger(lp, cfg.LogCfg); err != nil {
		log.Fatal(err)
	}
	defer logger.CloseLoggerFile()

	start := time.Now()

	src, err := csvsource.NewCSVSource(cfg.SupervisorCfg.TxSourceFile, cfg.SupervisorCfg.ExcludeContractTxs)
	if err != nil {
		log.Fatal(fmt.Errorf("open dataset: %w", err))
	}

	base, err := src.ReadTxs(cfg.SupervisorCfg.TxNumber)
	if err != nil {
		log.Fatal(fmt.Errorf("read dataset: %w", err))
	}

	// The dataset reader numbers txs consecutively (Nonce); the supervisor reads the same file in the
	// same order, so a reference's Nonce maps to base[Nonce-first].
	var first uint64
	if len(base) > 0 {
		first = base[0].Nonce
	}

	for i := range base {
		if base[i].Nonce != first+uint64(i) {
			log.Fatalf("dataset tx %d has nonce %d, want %d", i, base[i].Nonce, first+uint64(i))
		}
	}

	slog.Info("tx injector loaded the dataset", "txs", len(base), "load ms", time.Since(start).Milliseconds())

	p2p, _, err := loadnetwork.PrepareNetworkByCfg(cfg, lp)
	if err != nil {
		log.Fatal(fmt.Errorf("prepare network: %w", err))
	}

	conn := network.NewConnHandler(p2p)
	ctx := context.Background()

	var delivered, full, bad int64

	for {
		for _, w := range conn.DrainMsgBuffer() {
			switch w.GetMsgType() {
			case message.StopConsensusMessageType:
				slog.Info("tx injector stops", "delivered txs", delivered, "full txs", full, "rejected refs", bad)
				conn.Close()

				return
			case message.TxRefBatchMessageType:
				var b message.TxRefBatchMsg
				if err = gob.NewDecoder(bytes.NewReader(w.GetPayload())).Decode(&b); err != nil {
					slog.Error("decode tx reference batch", "err", err)
					continue
				}

				txs := make([]transaction.Transaction, 0, len(b.Refs)+len(b.Full))

				for _, r := range b.Refs {
					if r.Nonce < first || r.Nonce-first >= uint64(len(base)) {
						bad++
						slog.Error("tx reference outside the dataset", "nonce", r.Nonce)

						continue
					}

					tx, err := message.RebuildTx(&base[r.Nonce-first], r)
					if err != nil {
						bad++
						slog.Error("rebuild tx", "err", err)

						continue
					}

					txs = append(txs, tx)
				}

				txs = append(txs, b.Full...)
				full += int64(len(b.Full))
				delivered += int64(len(txs))

				out, err := message.WrapMsg(&message.ReceiveTxsMsg{Txs: txs})
				if err != nil {
					slog.Error("wrap txs", "err", err)
					continue
				}

				conn.SendMsg2Dest(ctx, nodetopo.NodeInfo{ShardID: b.DestShard, NodeID: b.DestNode}, out)
			}
		}

		time.Sleep(10 * time.Millisecond)
	}
}
