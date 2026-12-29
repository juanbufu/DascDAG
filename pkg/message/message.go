package message

import (
	"bytes"
	"encoding/gob"
	"fmt"

	"github.com/HuangLab-SYSU/block-emulator-x/pkg/core/block"
	"github.com/HuangLab-SYSU/block-emulator-x/pkg/network/rpcserver"
)

// WrapMsg encodes different types of messages.
func WrapMsg(msg any) (*rpcserver.WrappedMsg, error) {
	msgType, err := getMsgType(msg)
	if err != nil {
		return nil, fmt.Errorf("getMsgType failed: %w", err)
	}

	var buf bytes.Buffer

	encoder := gob.NewEncoder(&buf)

	if err = encoder.Encode(msg); err != nil {
		return nil, fmt.Errorf("encoder failed: %w", err)
	}

	return &rpcserver.WrappedMsg{
		MsgType: msgType,
		Payload: buf.Bytes(),
	}, nil
}

func WrapProposal(b *block.Block) *Proposal {
	return &Proposal{b}
}

func getMsgType(msg any) (string, error) {
	var msgType string

	switch msg.(type) {
	case *StopConsensusMsg, StopConsensusMsg:
		msgType = StopConsensusMessageType
	case *CLPACloseMsg, CLPACloseMsg:
		msgType = CLPACloseMessageType

	case *PreprepareMsg, PreprepareMsg:
		msgType = PreprepareMessageType
	case *PrepareMsg, PrepareMsg:
		msgType = PrepareMessageType
	case *CommitMsg, CommitMsg:
		msgType = CommitMessageType
	case *ReceiveTxsMsg, ReceiveTxsMsg:
		msgType = ReceiveTxsMessageType
	case *CatchupReqMsg, CatchupReqMsg:
		msgType = CatchupReqMessageType
	case *CatchupRespMsg, CatchupRespMsg:
		msgType = CatchupRespMessageType

	case *RelayBlockInfoMsg, RelayBlockInfoMsg:
		msgType = RelayBlockInfoMessageType

	case *BrokerBlockInfoMsg, BrokerBlockInfoMsg:
		msgType = BrokerBlockInfoMessageType
	case *BrokerCLPATxSendAgainMsg, BrokerCLPATxSendAgainMsg:
		msgType = BrokerCLPATxSendAgainMessageType

	case *CLPARepartitionStartMsg, CLPARepartitionStartMsg:
		msgType = CLPARepartitionStartMessageType
	case *FTLMigrationMsg, FTLMigrationMsg:
		msgType = FTLMigrationMessageType
	case *AccountMigrationMsg, AccountMigrationMsg:
		msgType = AccountMigrationMessageType

	case *DAGBlockGossipMsg, DAGBlockGossipMsg:
		msgType = DAGBlockGossipMessageType
	case *DAGTxReqMsg, DAGTxReqMsg:
		msgType = DAGTxReqMessageType
	case *DAGTxRespMsg, DAGTxRespMsg:
		msgType = DAGTxRespMessageType
	case *DAGMissingReqMsg, DAGMissingReqMsg:
		msgType = DAGMissingReqMessageType
	case *DAGMissingRespMsg, DAGMissingRespMsg:
		msgType = DAGMissingRespMessageType

	case *CommitteePreprepareMsg, CommitteePreprepareMsg:
		msgType = CommitteePreprepareMessageType
	case *CommitteePrepareMsg, CommitteePrepareMsg:
		msgType = CommitteePrepareMessageType
	case *CommitteeCommitMsg, CommitteeCommitMsg:
		msgType = CommitteeCommitMessageType
	case *CommitteeViewChangeMsg, CommitteeViewChangeMsg:
		msgType = CommitteeViewChangeMessageType
	case *CommitteeDecisionMsg, CommitteeDecisionMsg:
		msgType = CommitteeDecisionMessageType
	case *CommitteeShardRootMsg, CommitteeShardRootMsg:
		msgType = CommitteeShardRootMessageType

	case *ElectionShareMsg, ElectionShareMsg:
		msgType = ElectionShareMessageType
	case *ElectionLotteryMsg, ElectionLotteryMsg:
		msgType = ElectionLotteryMessageType
	case *LeaderAnnounceMsg, LeaderAnnounceMsg:
		msgType = LeaderAnnounceMessageType
	case *CrossContentMsg, CrossContentMsg:
		msgType = CrossContentMessageType
	case *TxRefBatchMsg, TxRefBatchMsg:
		msgType = TxRefBatchMessageType
	case *CrossReportMsg, CrossReportMsg:
		msgType = CrossReportMessageType
	case *CrossInventoryMsg, CrossInventoryMsg:
		msgType = CrossInventoryMessageType
	case *CrossBatchReqMsg, CrossBatchReqMsg:
		msgType = CrossBatchReqMessageType
	case *CrossConsensusMsg, CrossConsensusMsg:
		msgType = CrossConsensusMessageType
	case *CARevocationMsg, CARevocationMsg:
		msgType = CARevocationMessageType

	case *DAGMetricReportMsg, DAGMetricReportMsg:
		msgType = DAGMetricReportMessageType

	case *DAGBFTVertexMsg, DAGBFTVertexMsg:
		msgType = DAGBFTVertexMessageType
	case *DAGBFTVoteMsg, DAGBFTVoteMsg:
		msgType = DAGBFTVoteMessageType
	case *DAGBFTCertMsg, DAGBFTCertMsg:
		msgType = DAGBFTCertMessageType
	case *DAGBFTMissingReqMsg, DAGBFTMissingReqMsg:
		msgType = DAGBFTMissingReqMessageType
	case *DAGBFTMissingRespMsg, DAGBFTMissingRespMsg:
		msgType = DAGBFTMissingRespMessageType
	case *DAGBFTRelayMsg, DAGBFTRelayMsg:
		msgType = DAGBFTRelayMessageType
	case *DAGBFTRelayAckMsg, DAGBFTRelayAckMsg:
		msgType = DAGBFTRelayAckMessageType
	case *DAGBFTCloseMsg, DAGBFTCloseMsg:
		msgType = DAGBFTCloseMessageType

	default:
		return "", fmt.Errorf("unknown msg type: %T", msg)
	}

	return msgType, nil
}
