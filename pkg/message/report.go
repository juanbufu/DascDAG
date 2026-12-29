package message

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
)

// Local block reports (system.report_mode: local). A block report (RelayBlockInfoMsg /
// BrokerBlockInfoMsg) carries every tx of a committed block and only serves measurement, except for a
// few fields the supervisor's committee logic reads: the tx counts (stop rule), sender/recipient of
// inner and broker-2 txs (CLPA graph) and the broker fields of broker txs (broker confirmation). With
// local reports the node appends the full report to a file on its own disk and sends a lean copy that
// keeps exactly those fields; the measurement is replayed from the files after the run, in the order
// the supervisor received the lean copies, so it is identical to live measurement while the monitoring
// traffic stays off the network under test.

// ReportKey identifies a block report: the reporting node and its report sequence number.
type ReportKey struct {
	ReportShard, ReportNode int64
	ReportSeq               uint64
	Lean                    bool
	// LeanCounts are the lengths of the tx lists a lean copy omits (in message field order).
	LeanCounts []int
}

// Counts returns the numbers of inner, relay-1 and relay-2 txs (also of a lean copy).
func (m *RelayBlockInfoMsg) Counts() (inner, r1, r2 int) {
	if m.Lean && len(m.LeanCounts) == 3 {
		return m.LeanCounts[0], m.LeanCounts[1], m.LeanCounts[2]
	}

	return len(m.InnerShardTxs), len(m.Relay1Txs), len(m.Relay2Txs)
}

// Counts returns the numbers of inner, broker-1, broker-2, relay-1 and relay-2 txs (also of a lean
// copy, which keeps the inner and broker txs as skeletons).
func (m *BrokerBlockInfoMsg) Counts() (inner, b1, b2, r1, r2 int) {
	if m.Lean && len(m.LeanCounts) == 2 {
		return len(m.InnerShardTxs), len(m.Broker1Txs), len(m.Broker2Txs), m.LeanCounts[0], m.LeanCounts[1]
	}

	return len(m.InnerShardTxs), len(m.Broker1Txs), len(m.Broker2Txs), len(m.Relay1Txs), len(m.Relay2Txs)
}

// ReportRecord is one full report in a node's report file.
type ReportRecord struct {
	Key     ReportKey
	MsgType string
	Payload []byte
}

type reportRecorder struct {
	mu          sync.Mutex
	f           *os.File
	enc         *gob.Encoder
	shard, node int64
	seq         uint64
	// relayEdges keeps sender/recipient of relay reports (the CLPA relay committee builds its graph
	// from them); otherwise a lean relay report carries only counts.
	relayEdges bool
}

var recorder *reportRecorder

// ReportFileName is the per-node report file inside the report directory.
func ReportFileName(shard, node int64) string {
	return fmt.Sprintf("report_s%d_n%d.gob", shard, node)
}

// InitReportRecorder enables local reports for this process. relayEdges: keep the sender/recipient of
// relay-report txs (needed by the CLPA relay committee).
func InitReportRecorder(dir string, shard, node int64, relayEdges bool) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("mkdir report dir: %w", err)
	}

	f, err := os.Create(filepath.Join(dir, ReportFileName(shard, node)))
	if err != nil {
		return fmt.Errorf("create report file: %w", err)
	}

	recorder = &reportRecorder{f: f, enc: gob.NewEncoder(f), shard: shard, node: node, relayEdges: relayEdges}

	return nil
}

// CloseReportRecorder closes the report file and clears the active recorder.
func CloseReportRecorder() {
	if r := recorder; r != nil {
		recorder = nil
		r.mu.Lock()
		_ = r.f.Close()
		r.mu.Unlock()
	}
}

// WrapBlockReport wraps a block report for the supervisor. Without a recorder this is WrapMsg(msg);
// with one, the full report is stored locally and the returned message is its lean copy.
func WrapBlockReport(msg any) (*rpcserver.WrappedMsg, error) {
	if recorder == nil {
		return WrapMsg(msg)
	}

	r := recorder
	r.mu.Lock()
	defer r.mu.Unlock()

	r.seq++
	key := ReportKey{ReportShard: r.shard, ReportNode: r.node, ReportSeq: r.seq}

	var lean any

	switch m := msg.(type) {
	case *RelayBlockInfoMsg:
		m.ReportKey = key
		l := *m
		l.Lean = true

		if r.relayEdges {
			l.InnerShardTxs, l.Relay1Txs, l.Relay2Txs = edgeSkeleton(m.InnerShardTxs), edgeSkeleton(m.Relay1Txs), edgeSkeleton(m.Relay2Txs)
		} else {
			l.LeanCounts = []int{len(m.InnerShardTxs), len(m.Relay1Txs), len(m.Relay2Txs)}
			l.InnerShardTxs, l.Relay1Txs, l.Relay2Txs = nil, nil, nil
		}

		lean = &l
	case *BrokerBlockInfoMsg:
		m.ReportKey = key
		l := *m
		l.InnerShardTxs, l.Broker2Txs = edgeSkeleton(m.InnerShardTxs), brokerSkeleton(m.Broker2Txs, true)
		l.Broker1Txs = brokerSkeleton(m.Broker1Txs, false)
		l.LeanCounts = []int{len(m.Relay1Txs), len(m.Relay2Txs)}
		l.Relay1Txs, l.Relay2Txs = nil, nil
		l.Lean = true
		lean = &l
	default:
		return nil, fmt.Errorf("not a block report: %T", msg)
	}

	full, err := WrapMsg(msg)
	if err != nil {
		return nil, err
	}

	if err = r.enc.Encode(&ReportRecord{Key: key, MsgType: full.GetMsgType(), Payload: full.GetPayload()}); err != nil {
		return nil, fmt.Errorf("record block report: %w", err)
	}

	return WrapMsg(lean)
}

// edgeSkeleton keeps sender and recipient (CLPA graph edges).
func edgeSkeleton(txs []transaction.Transaction) []transaction.Transaction {
	if txs == nil {
		return nil
	}

	out := make([]transaction.Transaction, len(txs))

	for i := range txs {
		out[i].Sender, out[i].Recipient = txs[i].Sender, txs[i].Recipient
	}

	return out
}

// brokerSkeleton keeps the broker fields the broker committees confirm with, and sender/recipient when
// the txs also feed the CLPA graph (broker-2 txs).
func brokerSkeleton(txs []transaction.Transaction, edges bool) []transaction.Transaction {
	if txs == nil {
		return nil
	}

	out := make([]transaction.Transaction, len(txs))

	for i := range txs {
		if edges {
			out[i].Sender, out[i].Recipient = txs[i].Sender, txs[i].Recipient
		}

		out[i].BrokerStage = txs[i].BrokerStage
		out[i].Broker = txs[i].Broker
		out[i].BOriginalHash = txs[i].BOriginalHash
	}

	return out
}

// IsLeanReport tells whether w is a lean block report, and returns its key.
func IsLeanReport(w *rpcserver.WrappedMsg) (ReportKey, bool, error) {
	switch w.GetMsgType() {
	case RelayBlockInfoMessageType:
		var m RelayBlockInfoMsg
		if err := gobDecode(w.GetPayload(), &m); err != nil {
			return ReportKey{}, false, err
		}

		return m.ReportKey, m.Lean, nil
	case BrokerBlockInfoMessageType:
		var m BrokerBlockInfoMsg
		if err := gobDecode(w.GetPayload(), &m); err != nil {
			return ReportKey{}, false, err
		}

		return m.ReportKey, m.Lean, nil
	}

	return ReportKey{}, false, nil
}

func gobDecode(b []byte, v any) error {
	return gob.NewDecoder(bytes.NewReader(b)).Decode(v)
}

// ArrivalRecord is one message the supervisor received, in arrival order: either the full message or,
// for a lean block report, only its key (the full report is in the reporting node's file).
type ArrivalRecord struct {
	Lean    bool
	Key     ReportKey
	MsgType string
	Payload []byte
}

// ArrivalLog records the supervisor's received messages (system.report_mode: local).
type ArrivalLog struct {
	f   *os.File
	enc *gob.Encoder
}

// ArrivalFileName is the arrival log inside the supervisor's result directory.
const ArrivalFileName = "arrivals.gob"

func NewArrivalLog(dir string) (*ArrivalLog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	f, err := os.Create(filepath.Join(dir, ArrivalFileName))
	if err != nil {
		return nil, fmt.Errorf("create arrival log: %w", err)
	}

	return &ArrivalLog{f: f, enc: gob.NewEncoder(f)}, nil
}

// Record appends w (or the key of a lean report).
func (a *ArrivalLog) Record(w *rpcserver.WrappedMsg) error {
	key, lean, err := IsLeanReport(w)
	if err != nil {
		return err
	}

	rec := ArrivalRecord{Lean: lean, Key: key, MsgType: w.GetMsgType()}
	if !lean {
		rec.Payload = w.GetPayload()
	}

	return a.enc.Encode(&rec)
}

func (a *ArrivalLog) Close() error { return a.f.Close() }

// ReplayMessages rebuilds the supervisor's received message stream: arrivals in order, each lean
// report replaced by the full report recorded by its node. It fails if a full report is missing.
func ReplayMessages(arrivalPath string, reportFiles []string) ([]*rpcserver.WrappedMsg, error) {
	type reportID struct {
		shard, node int64
		seq         uint64
	}

	idOf := func(k ReportKey) reportID { return reportID{k.ReportShard, k.ReportNode, k.ReportSeq} }
	full := make(map[reportID]*ReportRecord)

	for _, fp := range reportFiles {
		f, err := os.Open(fp)
		if err != nil {
			return nil, err
		}

		dec := gob.NewDecoder(f)

		for {
			var r ReportRecord
			if err = dec.Decode(&r); err != nil {
				break
			}

			rr := r
			full[idOf(r.Key)] = &rr
		}

		_ = f.Close()

		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("read %s: %w", fp, err)
		}
	}

	f, err := os.Open(arrivalPath)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	dec := gob.NewDecoder(f)

	var out []*rpcserver.WrappedMsg

	for {
		var a ArrivalRecord
		if err = dec.Decode(&a); err != nil {
			break
		}

		if !a.Lean {
			out = append(out, &rpcserver.WrappedMsg{MsgType: a.MsgType, Payload: a.Payload})
			continue
		}

		r, ok := full[idOf(a.Key)]
		if !ok {
			return nil, fmt.Errorf("full report %+v not found", idOf(a.Key))
		}

		out = append(out, &rpcserver.WrappedMsg{MsgType: r.MsgType, Payload: r.Payload})
	}

	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("read arrivals: %w", err)
	}

	return out, nil
}
