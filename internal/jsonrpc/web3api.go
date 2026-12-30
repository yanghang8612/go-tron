package jsonrpc

import (
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/tronprotocol/go-tron/version"
)

// Web3API implements the "web3" JSON-RPC namespace on the reflection-based
// internal/rpc framework.
//
// The framework maps method names by reflection: an exported method M on a
// service registered under name "web3" is invoked as web3_<m>, where <m> is M
// with its first letter lowered. So ClientVersion -> web3_clientVersion and
// Sha3 -> web3_sha3. Positional params are decoded into the method arguments
// by their Go types; a single 0-or-1-or-2-value return is (result[, error]).
type Web3API struct{}

// ClientVersion serves web3_clientVersion.
func (Web3API) ClientVersion() string { return version.Web3ClientVersion() }

// Sha3 serves web3_sha3 using Java's lenient byte syntax.
func (Web3API) Sha3(input string) (string, error) {
	data, err := decodeAddressHex(input)
	if err != nil {
		return "", &invalidParamsError{message: "invalid input value"}
	}
	return hexBytes(crypto.Keccak256(data)), nil
}
