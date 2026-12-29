package message

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/account"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/transaction"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/nodetopo"
)

// Local tx injection (system.inject_mode: local). Every host holds the same tx dataset (CSV), and a tx
// read by the supervisor is fully determined by its dataset position (= its Nonce), its timestamps and,
// for a broker tx, the broker fields. The supervisor keeps all its scheme logic (routing, CLPA
// mapping, broker txs) but sends each host's tx injector only these references; the injector rebuilds
// the txs and delivers them to the target node on its own host. Client traffic thus enters every host
// locally instead of crossing the network under test from the supervisor's host. A tx that is not a
// plain or broker dataset tx is sent in full.

const TxRefBatchMessageType = "TxRefBatch"

// TxRef is the compact form of a dataset tx (or of a broker tx made from one).
type TxRef struct {
	Nonce        uint64 // dataset position
	CreateNs     int64
	Broker       bool
	Stage        uint8
	BrokerAddr   account.Address
	OrigCreateNs int64
	NonceBroker  uint64
	Check        uint64 // first 8 bytes of the tx hash, verified by the injector
}

// TxRefBatchMsg asks an injector to deliver txs to one node of its host.
type TxRefBatchMsg struct {
	DestShard, DestNode int64
	Refs                []TxRef
	Full                []transaction.Transaction
}

func hashPrefix(tx *transaction.Transaction) (uint64, error) {
	h, err := tx.Hash()
	if err != nil {
		return 0, err
	}

	var v uint64
	for _, b := range h[:8] {
		v = v<<8 | uint64(b)
	}

	return v, nil
}

// MakeTxRef returns the reference of a plain or broker dataset tx; ok is false for other txs.
func MakeTxRef(tx *transaction.Transaction) (TxRef, bool) {
	if tx.RelayStage != 0 || len(tx.ROriginalHash) != 0 || len(tx.Data) != 0 || len(tx.Signature) != 0 ||
		tx.HeightLock != 0 || tx.HeightCurrent != 0 || tx.GasLimit != transaction.DefaultGasLimit ||
		(tx.PriorityFee != nil && tx.PriorityFee.Sign() != 0) {
		return TxRef{}, false
	}

	chk, err := hashPrefix(tx)
	if err != nil {
		return TxRef{}, false
	}

	r := TxRef{Nonce: tx.Nonce, CreateNs: tx.CreateTime.UnixNano(), Check: chk}

	if len(tx.BOriginalHash) != 0 {
		r.Broker, r.Stage, r.BrokerAddr = true, uint8(tx.BrokerStage), tx.Broker
		r.OrigCreateNs, r.NonceBroker = tx.OriginalTxCreateTime.UnixNano(), tx.NonceBroker
	}

	return r, true
}

// RebuildTx rebuilds the tx of r from its dataset tx base (Nonce = r.Nonce) and verifies it.
func RebuildTx(base *transaction.Transaction, r TxRef) (transaction.Transaction, error) {
	tx := *base
	tx.CreateTime = time.Unix(0, r.CreateNs)

	if r.Broker {
		orig := *base
		orig.CreateTime = time.Unix(0, r.OrigCreateNs)

		th, err := orig.Hash()
		if err != nil {
			return tx, err
		}

		tx.BrokerTxOpt = transaction.BrokerTxOpt{
			BrokerStage: uint(r.Stage), Broker: r.BrokerAddr, BOriginalHash: th,
			OriginalTxCreateTime: orig.CreateTime, NonceBroker: r.NonceBroker,
		}
	}

	chk, err := hashPrefix(&tx)
	if err != nil {
		return tx, err
	}

	if chk != r.Check {
		return tx, fmt.Errorf("rebuilt tx %d does not match its reference", r.Nonce)
	}

	return tx, nil
}

// refInjection is the supervisor-side state of local injection.
var refInjection struct {
	sync.Mutex
	enabled  bool
	injector map[nodetopo.NodeInfo]nodetopo.NodeInfo // node -> injector of its host
}

// EnableRefInjection makes SendWrappedTxs2Shards send references to the injector on each target
// node's host. ipTable is the run's ip table; injectors are its InjectorShardID entries, matched to
// nodes by IP address.
func EnableRefInjection(ipTable map[int64]map[int64]string) error {
	hostOf := func(addr string) string {
		h, _, err := net.SplitHostPort(addr)
		if err != nil {
			return strings.TrimSpace(addr)
		}

		return h
	}

	inj := make(map[string]nodetopo.NodeInfo)
	for id, addr := range ipTable[nodetopo.InjectorShardID] {
		inj[hostOf(addr)] = nodetopo.NodeInfo{ShardID: nodetopo.InjectorShardID, NodeID: id}
	}

	if len(inj) == 0 {
		return fmt.Errorf("ip table has no injectors (shard %d)", nodetopo.InjectorShardID)
	}

	m := make(map[nodetopo.NodeInfo]nodetopo.NodeInfo)

	for shard, nodes := range ipTable {
		if shard == nodetopo.InjectorShardID || shard == nodetopo.SupervisorShardID {
			continue
		}

		for id, addr := range nodes {
			i, ok := inj[hostOf(addr)]
			if !ok {
				return fmt.Errorf("no injector on the host of node %d/%d (%s)", shard, id, addr)
			}

			m[nodetopo.NodeInfo{ShardID: shard, NodeID: id}] = i
		}
	}

	refInjection.Lock()
	refInjection.enabled, refInjection.injector = true, m
	refInjection.Unlock()

	return nil
}

// sendTxsViaInjectors is SendWrappedTxs2Shards under local injection.
func sendTxsViaInjectors(ctx context.Context, txs [][]transaction.Transaction, conn *network.ConnHandler, r nodetopo.NodeMapper) error {
	refInjection.Lock()
	injOf := refInjection.injector
	refInjection.Unlock()

	for i, shardTxs := range txs {
		if len(shardTxs) == 0 {
			continue
		}

		l, err := r.GetLeader(int64(i))
		if err != nil {
			return fmt.Errorf("GetLeader failed: %w", err)
		}

		inj, ok := injOf[l]
		if !ok {
			return fmt.Errorf("no injector for node %v", l)
		}

		b := &TxRefBatchMsg{DestShard: l.ShardID, DestNode: l.NodeID, Refs: make([]TxRef, 0, len(shardTxs))}

		for k := range shardTxs {
			if ref, ok := MakeTxRef(&shardTxs[k]); ok {
				b.Refs = append(b.Refs, ref)
			} else {
				b.Full = append(b.Full, shardTxs[k])
			}
		}

		w, err := WrapMsg(b)
		if err != nil {
			return err
		}

		conn.SendMsg2Dest(ctx, inj, w)
	}

	return nil
}

// InjectorNodes returns the injectors (they get the supervisor's stop message too).
func InjectorNodes() []nodetopo.NodeInfo {
	refInjection.Lock()
	defer refInjection.Unlock()

	seen := make(map[nodetopo.NodeInfo]bool)

	var out []nodetopo.NodeInfo

	for _, i := range refInjection.injector {
		if !seen[i] {
			seen[i] = true
			out = append(out, i)
		}
	}

	return out
}

// RefInjectionEnabled tells whether local injection is on in this process.
func RefInjectionEnabled() bool {
	refInjection.Lock()
	defer refInjection.Unlock()

	return refInjection.enabled
}
