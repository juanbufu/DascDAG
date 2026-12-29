// Command measurereplay produces the supervisor's measurement results for a run with local block
// reports (system.report_mode: local): it reads the supervisor's arrival log, substitutes every lean
// block report with the full report recorded by its node, and feeds the messages, in arrival order, to
// the same measurement module the supervisor uses live.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/HuangLab-SYSU/block-emulator-x/config"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/message"
	"github.com/HuangLab-SYSU/block-emulator-x/supervisor"
)

func main() {
	configPath := flag.String("config", "config.yaml", "config of the run")
	reportsGlob := flag.String("reports", "", "glob of the node report files (report_s*_n*.gob)")
	flag.Parse()

	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Fatal(fmt.Errorf("load config: %w", err))
	}

	files, err := filepath.Glob(*reportsGlob)
	if err != nil {
		log.Fatal(err)
	}

	msgs, err := message.ReplayMessages(filepath.Join(cfg.SupervisorCfg.ResultOutputDir, message.ArrivalFileName), files)
	if err != nil {
		log.Fatal(fmt.Errorf("rebuild the received messages: %w", err))
	}

	ms, err := supervisor.NewMeasure(cfg.SupervisorCfg)
	if err != nil {
		log.Fatal(err)
	}

	for _, w := range msgs {
		if err = ms.UpdateMeasureRecord(w); err != nil {
			fmt.Fprintln(os.Stderr, "measure update:", err)
		}
	}

	if err = ms.OutputResultAndClose(); err != nil {
		log.Fatal(fmt.Errorf("output results: %w", err))
	}

	fmt.Printf("replayed %d messages from %d report files into %s\n", len(msgs), len(files), cfg.SupervisorCfg.ResultOutputDir)
}
