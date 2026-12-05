package net

import (
	"strings"
	"testing"

	ethcrypto "github.com/ethereum/go-ethereum/crypto"
	tcommon "github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// P0-B4: pbftDataKey must share the `pbftNo + "_"` prefix so removeNoLock
// actually frees agreePare, agreeCommit, and dataSignCache without leaking memory
// or allowing duplicate signatures across retries/reorgs.
func TestWave1_PbftRemoveNoLockFreesSlotMaps(t *testing.T) {
	h, bc := makePbftHandlerForTest(t)
	key, err := ethcrypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	payload, addr := makePbftPayloadAndAddr(t, key, 100, corepb.PBFTMessage_PREPARE, corepb.PBFTMessage_BLOCK)
	bc.SetActiveWitnessesForTest([]tcommon.Address{addr})

	raw := &corepb.PBFTMessage_Raw{
		MsgType:  corepb.PBFTMessage_PREPARE,
		DataType: corepb.PBFTMessage_BLOCK,
		ViewN:    100,
		Epoch:    5000,
		Data:     []byte{0x01, 0x02, 0x03, 0x04},
	}
	no := pbftNo(raw.ViewN, raw.DataType)
	dk := pbftDataKey(raw.ViewN, raw.Epoch, raw.DataType, raw.Data)
	if !strings.HasPrefix(dk, no+"_") {
		t.Fatalf("pbftDataKey %q does not start with pbftNo prefix %q", dk, no+"_")
	}

	_ = payload
	h.smMu.Lock()
	h.recordSlotDataKeyLocked(no, dk)
	h.agreePare[dk] = 1
	h.agreeCommit[dk] = 1
	h.dataSignCache[dk] = [][]byte{{0x01}}
	h.removeNoLock(no)
	gotPare := len(h.agreePare)
	gotCommit := len(h.agreeCommit)
	gotSign := len(h.dataSignCache)
	gotIndex := len(h.slotDataKeys)
	h.smMu.Unlock()

	if gotPare != 0 || gotCommit != 0 || gotSign != 0 || gotIndex != 0 {
		t.Fatalf("removeNoLock leaked entries: agreePare=%d agreeCommit=%d dataSignCache=%d slotDataKeys=%d",
			gotPare, gotCommit, gotSign, gotIndex)
	}
}
