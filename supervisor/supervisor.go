package supervisor

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/committee"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor/measure"
)

const wmBufferSize = 1 << 16

type Supervisor struct {
	r    nodetopo.NodeMapper  // r give the information of other nodes.
	conn *network.ConnHandler // conn is the p2p-connections among consensus nodes, i.e., network layer.

	committee committee.Committee // committee controls the message sending and some consensus algorithms.

	measure       measure.Measure            // measure is the stats' module.
	measureMsgBuf chan *rpcserver.WrappedMsg // measureMsgBuf is the buffer of wrapped messages.
	measureDone   chan struct{}              // measureDone is to make sure that the measure subroutine will quit.

	cfg config.SupervisorCfg

	// arrivals (system.report_mode: local) records the received messages for the measurement replay
	// instead of measuring live.
	arrivals *message.ArrivalLog
}

func NewSupervisor(conn *network.ConnHandler, r nodetopo.NodeMapper, cfg config.SupervisorCfg) (*Supervisor, error) {
	var (
		ms  measure.Measure
		com committee.Committee
		err error
	)

	// Local reports: measured after the run by cmd/measurereplay (which creates the result files).
	if cfg.ReportMode != "local" {
		if ms, err = NewMeasure(cfg); err != nil {
			return nil, err
		}
	}

	com, err = newCommittee(conn, r, cfg)
	if err != nil {
		return nil, err
	}

	if err = os.MkdirAll(cfg.ResultOutputDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create result output directory: %w", err)
	}

	var arrivals *message.ArrivalLog
	if cfg.ReportMode == "local" {
		if arrivals, err = message.NewArrivalLog(cfg.ResultOutputDir); err != nil {
			return nil, err
		}
	}

	return &Supervisor{
		arrivals: arrivals,
		conn:     conn,
		r:        r,

		measure:       ms,
		committee:     com,
		measureMsgBuf: make(chan *rpcserver.WrappedMsg, wmBufferSize),
		measureDone:   make(chan struct{}),

		cfg: cfg,
	}, nil
}

func (s *Supervisor) Start() error {
	tk := time.NewTicker(time.Second)

	go s.measureSubroutine()

	defer tk.Stop()

	slog.Info("supervisor main-goroutine started")

	for range tk.C {
		if s.committee.ShouldStop() {
			break
		}

		ctx := context.Background()

		// handle messages from connections first
		msgList := s.conn.DrainMsgBuffer()

		for _, msg := range msgList {
			// Handle messages in the measure module which is run in another routine (measure routine),
			// or record them for the measurement replay (local reports).
			if s.arrivals != nil {
				if err := s.arrivals.Record(msg); err != nil {
					slog.ErrorContext(ctx, "failed to record arrival", "err", err)
				}
			} else {
				s.measureMsgBuf <- msg
			}
			// Handle messages in the contract execution module which in run in another routine.

			// The messages should be handled by the committee
			if err := s.committee.HandleMsg(ctx, msg); err != nil {
				slog.ErrorContext(ctx, "failed to handle msg", "err", err)
			}
		}

		if err := s.committee.SendTxsAndConsensus(ctx); err != nil {
			slog.ErrorContext(ctx, "failed to send txs and consensus messages", "err", err)
		}
	}

	// close the wrapped message buffer, and wait all measures are handled.
	close(s.measureMsgBuf)
	<-s.measureDone

	// output the measure result (local reports: measured by cmd/measurereplay after the run)
	if s.arrivals != nil {
		if err := s.arrivals.Close(); err != nil {
			slog.Error("failed to close the arrival log", "err", err)
		}

		slog.Info("arrival log written; run measurereplay for the results", "dir", s.cfg.ResultOutputDir)
	} else if err := s.measure.OutputResultAndClose(); err != nil {
		slog.Error("failed to output result", "err", err)
	} else {
		slog.Info("successfully output the result", "dir", s.cfg.ResultOutputDir)
	}

	// Send 'stop consensus message' to the consensus nodes.
	wMsg, err := message.WrapMsg(&message.StopConsensusMsg{})
	if err != nil {
		return fmt.Errorf("failed to wrap stop consensus message: %w", err)
	}

	destNodes := make([]nodetopo.NodeInfo, 0)

	for i := range s.cfg.ShardNum {
		ls, err := s.r.GetNodesInShard(i)
		if err != nil {
			return fmt.Errorf("get all leaders failed when trying to send stop: %w", err)
		}

		destNodes = append(destNodes, ls...)
	}

	destNodes = append(destNodes, message.InjectorNodes()...)

	s.conn.GroupBroadcastMessage(context.Background(), destNodes, wMsg)

	slog.Info("supervisor is closing")
	s.conn.Close()

	return nil
}

func (s *Supervisor) measureSubroutine() {
	slog.Info("supervisor measure subroutine started")

	for wm := range s.measureMsgBuf {
		if err := s.measure.UpdateMeasureRecord(wm); err != nil {
			slog.Error("failed to update measure record", "err", err)
		}
	}

	s.measureDone <- struct{}{}
}
