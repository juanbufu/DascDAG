package main

import (
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"path/filepath"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/cmd/loadnetwork"
	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/dagbft"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/pbft"
	"github.com/HuangLab-SYSU/block-emulator-x/consensus/xdag"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/logger"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"

	_ "net/http/pprof"
)

const (
	nodeWaitingTime     = 5 * time.Second
	pprofPortLowerBound = 5000
)

var (
	configPath = flag.String("config", "config.yaml", "path to config file")
	// pprof is a tool to sample the program and collect the runtime data.
	pprofPort = flag.Int(
		"pprof-port",
		0,
		fmt.Sprintf("port to serve pprof; the port should be larger than %d", pprofPortLowerBound),
	)
)

func main() {
	flag.Parse()

	lp, err := config.LoadLocalParams()
	if err != nil {
		log.Fatal(fmt.Errorf("load local parameters failed: %w", err))
	}

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Fatal(fmt.Errorf("load config: %w", err))
	}

	if pprofPort != nil && *pprofPort >= pprofPortLowerBound {
		go func() { log.Println(http.ListenAndServe(fmt.Sprintf(":%d", *pprofPort), nil)) }()
	}

	// set the default logger here
	if err = logger.InitLogger(lp, cfg.LogCfg); err != nil {
		log.Fatal(fmt.Errorf("init logger failed: %w", err))
	}

	defer logger.CloseLoggerFile()

	if cfg.GlobalSys.ReportMode == "local" {
		dir := filepath.Join(cfg.ConsensusNodeCfg.BlockRecordDir, "reports")

		relayEdges := config.IsCLPARelayConsensus(cfg.GlobalSys.ConsensusType)
		if err = message.InitReportRecorder(dir, lp.ShardID, lp.NodeID, relayEdges); err != nil {
			log.Fatal(fmt.Errorf("init local block reports: %w", err))
		}

		defer message.CloseReportRecorder()
	}

	p2p, nodeM, err := loadnetwork.PrepareNetworkByCfg(cfg, lp)
	if err != nil {
		log.Fatal(fmt.Errorf("prepare network: %w", err))
	}

	if config.IsDualLayerConsensus(cfg.GlobalSys.ConsensusType) {
		runDualLayerNode(cfg, lp, network.NewConnHandler(p2p), nodeM)
		return
	}

	if config.IsShardedDAGBFTConsensus(cfg.GlobalSys.ConsensusType) {
		runShardedDAGBFTNode(cfg, lp, network.NewConnHandler(p2p), nodeM)
		return
	}

	consensusNode, err := pbft.NewPBFTNode(network.NewConnHandler(p2p), nodeM, cfg.ConsensusNodeCfg, *lp)
	if err != nil {
		log.Fatal(fmt.Errorf("failed to create a PBFT node: %w", err))
	}

	// Wait other nodes to start listening.
	time.Sleep(nodeWaitingTime)

	consensusNode.Start()
}

// runDualLayerNode validates the config strictly and runs the dual-layer DAG node.
// Infeasible committee quota configurations (e.g. strict_lt_half with 2 shards) fail here.
func runDualLayerNode(
	cfg *config.Config,
	lp *config.LocalParams,
	conn *network.ConnHandler,
	nodeM nodetopo.NodeMapper,
) {
	if err := cfg.Validate(); err != nil {
		conn.Close()
		logger.CloseLoggerFile()
		log.Fatal(fmt.Errorf("invalid config: %w", err))
	}

	node, err := xdag.NewNode(conn, nodeM, cfg.ConsensusNodeCfg, *lp)
	if err != nil {
		slog.Error("failed to create a dual-layer DAG node", "err", err)
		conn.Close()
		logger.CloseLoggerFile()
		log.Fatal(fmt.Errorf("failed to create a dual-layer DAG node: %w", err))
	}

	// Wait other nodes to start listening.
	time.Sleep(nodeWaitingTime)

	if err = node.Start(); err != nil {
		slog.Error("dual-layer DAG node stopped with error", "err", err)
	}
}

func runShardedDAGBFTNode(
	cfg *config.Config,
	lp *config.LocalParams,
	conn *network.ConnHandler,
	nodeM nodetopo.NodeMapper,
) {
	if err := cfg.Validate(); err != nil {
		conn.Close()
		logger.CloseLoggerFile()
		log.Fatal(fmt.Errorf("invalid config: %w", err))
	}

	node, err := dagbft.NewNode(conn, nodeM, cfg.ConsensusNodeCfg, *lp)
	if err != nil {
		slog.Error("failed to create a sharded_dagbft node", "err", err)
		conn.Close()
		logger.CloseLoggerFile()
		log.Fatal(fmt.Errorf("failed to create a sharded_dagbft node: %w", err))
	}

	// Wait other nodes to start listening.
	time.Sleep(nodeWaitingTime)

	if err = node.Start(); err != nil {
		slog.Error("sharded_dagbft node stopped with error", "err", err)
	}
}
