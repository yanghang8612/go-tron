package tronapi

import (
	"fmt"

	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"github.com/tronprotocol/go-tron/version"
	"google.golang.org/protobuf/proto"
)

// ReadNodeInfo fills the Java fields from available node data. Do not mutate
// a backend's cached diagnostics or synthesize a connection direction.
func ReadNodeInfo(b Backend) *NodeInfo {
	var out NodeInfo
	if info := b.GetNodeInfo(); info != nil {
		out = *info
	}
	if out.ConfigNodeInfo == nil {
		out.ConfigNodeInfo = &NodeConfigInfo{SupportConstant: true}
	} else {
		out.ConfigNodeInfo = proto.CloneOf(out.ConfigNodeInfo)
	}
	if out.ConfigNodeInfo.CodeVersion == "" {
		out.ConfigNodeInfo.CodeVersion = version.ClientCodeVersion()
	}
	if out.Block == "" {
		if head := b.CurrentBlock(); head != nil {
			out.CurrentBlock = head.Number()
			out.Block = nodeBlockID(head)
		} else {
			out.Block = fmt.Sprintf("Num:%d", out.CurrentBlock)
		}
	}
	if out.SolidityBlock == "" {
		n := b.SolidifiedBlockNum()
		if block, err := b.GetBlockByNumber(n); err == nil && block != nil && block.Number() == n {
			out.SolidityBlock = nodeBlockID(block)
		}
	}
	if out.PeerList == nil {
		out.PeerList = []*corepb.NodeInfo_PeerInfo{}
		if peers, err := b.ListNodes(); err == nil {
			for _, p := range peers {
				if p != nil {
					out.PeerList = append(out.PeerList, &corepb.NodeInfo_PeerInfo{Host: p.Host, Port: int32(p.Port)})
				}
			}
		}
	}
	if out.CurrentConnectCount == 0 {
		out.CurrentConnectCount = max(int32(len(out.PeerList)), out.ActiveConnectCount+out.PassiveConnectCount)
		if out.CurrentConnectCount == 0 && out.Sync != nil {
			out.CurrentConnectCount = int32(out.Sync.PeerCount)
		}
	}
	return &out
}

func nodeBlockID(b *types.Block) string {
	return fmt.Sprintf("Num:%d,ID:%x", b.Number(), types.CanonicalJavaBlockHash(b).Bytes())
}
