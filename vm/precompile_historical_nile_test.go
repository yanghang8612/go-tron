//go:build sapling && cgo

package vm

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/tronprotocol/go-tron/core/zksnark"
	"github.com/tronprotocol/go-tron/params"
)

// Generated with librustzcash using the two proving parameters from
// java-tron 00cc7df82c. Value 7, position zero, sighash 42 (little-endian).
// Rust checked each proof with the original VK before export.
func TestHistoricalNileShieldedProofs(t *testing.T) {
	if err := zksnark.CheckProofParams(); err != nil {
		t.Skip(err)
	}
	decode := func(s string) []byte {
		t.Helper()
		b, err := hex.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	recvBytes := decode("8d1ae734a5575755ce26ff8708d9208c2608aee410804debe3d0c3191f884c28ead73cde6f3c9f93b12aee1eb36dd112" +
		"2be04088648d378c3702bacd48d2441dca57eb0c59a5e26ed4572bea7865cfabb88b9fbdb37c5d1b606adff4ebd24bd8" +
		"a095b1582aa71c8452775f46dafe3e0256483f81bf8b79ff4585b482b5e07e1fc86bf200d2295ca33bf5a2d6786588a0" +
		"92e0da82fc1a276d84ad7635767ddd06a8c95fb3e10802998f77ecafd4d79128e6492bb1df8414ade2cfa9ab270d7417" +
		"194b6f44aa6e13011beb520a2073fad2efbdddf155da5205554707cb9776b8dc02e99d47633d898d1b15084764bb8c14" +
		"864bf077f7428587f1cd4e02ee2c2f258fb16ce682ff62bd64d939b614a7d3eb451327433b12ad08df0073bb52768fd7")
	mintBytes := decode("ff9f58f59368ccb7f83828acb12174e395378cb8877aaf0c78972ca220d77634e34c6f1ffbeaea35a886fde4448ef73e" +
		"762a7b646189b14386a3764b1636a102")
	spendBytes := decode("79ebd9abdcc65f6d02c727f9c012a40ea174b34ae67893d15fa448c1e4b7521af6c6a0aefe7a78f7869914bb4a35eae0" +
		"f4cf76208290764bc014892a6f7a451cdb5a4bd5361e94200fbc04b8598971149ea9ab85f89a76dd2743cbf4d271f914" +
		"32b723d709d9ba86b35fb94e73bf4faf0239230df656613117a396107e7b6363a602da0ddb19cb4ed6c614e0c54a1e98" +
		"ae42309379871d59d8dd9a2c3425e941aa5861bda80aa27f99c55bbec878f36ca7b8e27657146598830c9e9d945ba97a" +
		"dc83cb16d856b9e1590ced2cb5f44bb6be917c0adbe9b467777fabadb932fdc11604336cf4304fbc9fa192a9f9727d97" +
		"5794f8ee59bb0e8a50f704086fbd8154c12a75d95aaa19844731b31a7a21ed60987ea55ec6c31817288635a713c70755" +
		"2e96484ebf0ccd6dcf8c32320df2fb437de08a4f4afb2b64c581c87d7f4d3a48bb0d9d70ac154ca6258521a388ecec83" +
		"55f702a01b708d820a40165947e373e4e12bd3576d18aad9c0af971165b22a7ce1cdffb16347250feedfaa9e38497208")
	transferBytes := decode("60d77de74a43d0ca3389d7a6fab693de0955c24bd2d26fcb5e2d48f9c4728b25f0f50c725cace8992d93ff88ff02f93b" +
		"81091f541fdd648ae45ac3991dee1101")
	burnSpendBytes := decode("79ebd9abdcc65f6d02c727f9c012a40ea174b34ae67893d15fa448c1e4b7521af6c6a0aefe7a78f7869914bb4a35eae0" +
		"f4cf76208290764bc014892a6f7a451c7c2fb0bb1c6feb17668fd3de524a2eb51c9dd97ece8accfdad5370797ae8e58b" +
		"32b723d709d9ba86b35fb94e73bf4faf0239230df656613117a396107e7b636399a2f25a250e1c24b4b8e9b2e9604ec4" +
		"5519298bbb8e5f9064daa35230d7f475b7daf463c6cb0443ffc9e5564fac5e94a93664fd744665f7e62fe37883248412" +
		"59f6a2084fe8e34340afa27e0371efbb1a0299bb3bd3abcd3d0d55c909aa1b9e023931516c974a7cba5713be6a7cf3f4" +
		"353f890e0dda69efcaa35c2d7e6254d95f69c94b69d272e8cb1ee4758107e3c98736fce1d6d79a8cdc0c7f6dc0f931c9" +
		"eafe1f1f4166d741336801e028c7ae24d56af68828ebe605fe31643aaa0d10dbbb0d9d70ac154ca6258521a388ecec83" +
		"55f702a01b708d820a40165947e373e4e12bd3576d18aad9c0af971165b22a7ce1cdffb16347250feedfaa9e38497208")
	burnBytes := decode("ac13356c86f27e7e1a55de4bd9c75b1d426986f78c9a5e544e405b0fd26bd79afc38e077cbab0a16f3441e7e045aa9e0" +
		"dca8e08e473a8f10d518a6311c443004")

	mint := make([]byte, 1504)
	copy(mint, recvBytes)
	copy(mint[288:], mintBytes)
	mint[383], mint[384] = 7, 42
	burn := make([]byte, 512)
	copy(burn, burnSpendBytes)
	copy(burn[416:], burnBytes)
	burn[415], burn[480] = 7, 42
	transfer := shieldedOneToOneInput(spendBytes, recvBytes)
	copy(transfer[96:], transferBytes)
	transfer[160] = 42
	// The original ABI omits the valueBalance word before the frontier.
	legacy := append(bytes.Clone(transfer[:192]), transfer[224:]...)
	for i, offset := range []int64{1280, 1632, 1728} {
		copy(legacy[i*32:], int64ToBytes32(offset))
	}
	for _, tc := range []struct {
		name    string
		p       PrecompiledContract
		input   []byte
		corrupt []int
	}{
		{"mint", &verifyMintProof{}, mint, []int{0, 32, 64, 96, 288, 383, 384}},
		{"burn", &verifyBurnProof{}, burn, []int{0, 32, 64, 96, 128, 320, 352, 415, 416, 480}},
		{"legacy transfer", &verifyTransferProof{}, legacy, []int{96, 1312, 1664, 1760}},
		{"transfer", &verifyTransferProof{}, transfer, []int{96, 160, 1344, 1472, 1696, 1792, 1888}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(machine *TVM, data []byte, want bool) {
				t.Helper()
				out, _, err := tc.p.Run(machine, zeroCaller, data, 200000)
				if err != nil || len(out) < 32 || (want && !bytes.Equal(out[:32], shieldedSuccessPayload())) || (!want && !bytes.Equal(out, shieldedFailurePayload())) {
					t.Fatalf("height %d, want success=%v: %x %v", machine.BlockNumber, want, out, err)
				}
			}
			machine := &TVM{GenesisHash: params.NileGenesisHash}
			for _, height := range []uint64{6360100, 6360101, 6999999, 7000000} {
				machine.BlockNumber = height
				check(machine, tc.input, height >= 6360101 && height < 7000000)
			}
			check(&TVM{BlockNumber: 6360101}, tc.input, false)
			machine.BlockNumber = 6360101
			if tc.name == "burn" {
				// The high bits of the nullifier form a separate public input.
				bad := bytes.Clone(tc.input)
				bad[31] ^= 0x80
				check(machine, bad, false)
			}
			for _, pos := range tc.corrupt {
				bad := bytes.Clone(tc.input)
				bad[pos] ^= 1
				check(machine, bad, false)
			}
		})
	}
}
