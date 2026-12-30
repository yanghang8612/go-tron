package state

import (
	"encoding/json"
	"fmt"
	"unicode/utf8"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/params"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
)

// Account name/ID uniqueness indexes are rooted into the reserved system
// account's SystemAccountIndex KV so they rewind with the full state root.
// They mirror java-tron's two reverse-lookup stores:
//
//   - AccountIndexStore (db "account-index"): account_name bytes -> 21-byte
//     owner address. Written by AccountUpdateContract and genesis; read by the
//     name-uniqueness precheck.
//   - AccountIdIndexStore (db "accountid-index"): account_id (a user-chosen
//     UTF-8 string, lower-cased before insert) -> 21-byte owner address.
//     Written by SetAccountIdContract; read by its uniqueness check and the
//     getaccountbyid RPC.
//
// Both share one domain (SystemAccountIndex) but address disjoint key-spaces.
// A single-byte tag disambiguates the two so a name can never collide with an
// id of the same bytes:
//
//	accountNameIndexTag || name        (name index)
//	accountIdIndexTag    || lower(id)   (id index)
//
// The value is the raw 21-byte owner address, identical to the prior flat
// `ani-`/`aid-` on-disk format, so no new value encoding is introduced.
const (
	accountNameIndexTag byte = 0x01
	accountIdIndexTag   byte = 0x02
)

// accountNameIndexKVKey is the SystemAccountIndex logical key for a name entry.
func accountNameIndexKVKey(accountName []byte) []byte {
	out := make([]byte, 1+len(accountName))
	out[0] = accountNameIndexTag
	copy(out[1:], accountName)
	return out
}

// accountIdIndexKVKey is the SystemAccountIndex logical key for an id entry.
// The id is lower-cased here (the java-tron AccountIdIndexStore boundary) so
// callers never have to, matching the prior flat accessor's behavior.
func accountIdIndexKVKey(accountID []byte) []byte {
	// Locale.ROOT includes multi-rune mappings such as U+0130 -> i + dot.
	if utf8.Valid(accountID) {
		return append([]byte{accountIdIndexTag}, cases.Lower(language.Und).Bytes(accountID)...)
	}
	lower := append([]byte(nil), accountID...)
	for i, c := range lower {
		if c >= 'A' && c <= 'Z' {
			lower[i] = c + 'a' - 'A'
		}
	}
	out := make([]byte, 1+len(lower))
	out[0] = accountIdIndexTag
	copy(out[1:], lower)
	return out
}

// ReadAccountNameIndex returns the owner address registered for accountName, or
// nil if none. A KV error is swallowed to nil, matching the prior rawdb reader.
func (s *StateDB) ReadAccountNameIndex(accountName []byte) []byte {
	raw, ok, err := s.ReadAccountNameIndexStrict(accountName)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read account name index %q", string(accountName)), err)
		return nil
	}
	if !ok {
		return nil
	}
	return raw
}

// SetBlackholeAddress pins the configured genesis account across view changes.
// A zero address restores automatic resolution.
func (s *StateDB) SetBlackholeAddress(addr tcommon.Address) {
	s.explicitBlackholeAddr = addr
	s.hasExplicitBlackholeAddr = addr != (tcommon.Address{})
	s.blackholeAddrCached = false
}

// BlackholeAddress follows AccountStore.setAccount. The mutable name index
// has no authority over the configured burn destination.
func (s *StateDB) BlackholeAddress() tcommon.Address {
	if s.hasExplicitBlackholeAddr {
		return s.explicitBlackholeAddr
	}
	if s.blackholeAddrCached {
		return s.blackholeAddr
	}
	addr, err := s.genesisBlackholeAddress()
	if err != nil {
		return params.BlackholeAddress
	}
	s.blackholeAddr, s.blackholeAddrCached = addr, true
	return addr
}

func (s *StateDB) genesisBlackholeAddress() (tcommon.Address, error) {
	if s.accountKVIndexStore == nil && s.db == nil {
		return params.BlackholeAddress, nil
	}
	reader := s.accountKVIndex()
	if reader == nil {
		return params.BlackholeAddress, nil
	}
	addr, ok, err := rawdb.ReadGenesisBlackholeAddressStrict(reader)
	if err != nil {
		return addr, s.recordStateError("read genesis blackhole address", err)
	}
	if ok {
		return addr, nil
	}
	hash, payload, present, err := rawdb.ReadStateGenesisRecipe(reader)
	if err != nil {
		return addr, s.recordStateError("read state genesis recipe", err)
	}
	if !present {
		hash, _, err = rawdb.ReadGenesisBlockHashStrict(reader)
		if err != nil {
			return addr, s.recordStateError("read genesis block hash", err)
		}
	}
	switch hash {
	case params.NileGenesisHash:
		for _, a := range params.DefaultNileGenesis().Accounts {
			if a.AccountName == "Blackhole" {
				return a.Address, nil
			}
		}
	case params.MainnetGenesisHash:
		return params.BlackholeAddress, nil
	default:
		if present {
			var recipe struct {
				Accounts []struct {
					Address     tcommon.Address `json:"address"`
					AccountName string          `json:"accountName"`
				} `json:"accounts"`
			}
			if err := json.Unmarshal(payload, &recipe); err != nil {
				return addr, s.recordStateError("decode state genesis recipe", err)
			}
			for i := len(recipe.Accounts) - 1; i >= 0; i-- {
				a := recipe.Accounts[i]
				if a.AccountName == "Blackhole" {
					if !a.Address.ValidPrefix() {
						return addr, s.recordStateError("decode state genesis recipe", fmt.Errorf("invalid blackhole address"))
					}
					return a.Address, nil
				}
			}
		}
	}
	return params.BlackholeAddress, nil
}

// HasAccountNameIndex reports whether accountName is registered. Mirrors
// java-tron AccountIndexStore.has, used by AccountUpdateActuator's uniqueness
// precheck.
func (s *StateDB) HasAccountNameIndex(accountName []byte) bool {
	ok, err := s.HasAccountNameIndexStrict(accountName)
	if err != nil {
		s.recordStateError(fmt.Sprintf("check account name index %q", string(accountName)), err)
		return false
	}
	return ok
}

// WriteAccountNameIndex stages a name->owner mapping. The error is non-nil only
// for an unregistered domain (a programmer error), since SystemAccountIndex is
// registered at init.
func (s *StateDB) WriteAccountNameIndex(accountName []byte, owner tcommon.Address) error {
	return s.SystemKVPut(kvdomains.SystemAccountIndex, accountNameIndexKVKey(accountName), owner.Bytes())
}

// DeleteAccountNameIndex removes a name mapping.
func (s *StateDB) DeleteAccountNameIndex(accountName []byte) error {
	return s.SystemKVDelete(kvdomains.SystemAccountIndex, accountNameIndexKVKey(accountName))
}

// ReadAccountIdIndex returns the owner address registered for accountID
// (case-insensitive), or nil if none. KV error swallowed to nil.
func (s *StateDB) ReadAccountIdIndex(accountID []byte) []byte {
	raw, ok, err := s.ReadAccountIdIndexStrict(accountID)
	if err != nil {
		s.recordStateError(fmt.Sprintf("read account id index %q", string(accountID)), err)
		return nil
	}
	if !ok {
		return nil
	}
	return raw
}

// HasAccountIdIndex reports whether accountID is registered (case-insensitive).
// Mirrors java-tron AccountIdIndexStore.has, used by SetAccountIdActuator's
// uniqueness precheck.
func (s *StateDB) HasAccountIdIndex(accountID []byte) bool {
	ok, err := s.HasAccountIdIndexStrict(accountID)
	if err != nil {
		s.recordStateError(fmt.Sprintf("check account id index %q", string(accountID)), err)
		return false
	}
	return ok
}

// WriteAccountIdIndex stages an id->owner mapping (id lower-cased internally).
func (s *StateDB) WriteAccountIdIndex(accountID []byte, owner tcommon.Address) error {
	return s.SystemKVPut(kvdomains.SystemAccountIndex, accountIdIndexKVKey(accountID), owner.Bytes())
}

// DeleteAccountIdIndex removes an id mapping (case-insensitive).
func (s *StateDB) DeleteAccountIdIndex(accountID []byte) error {
	return s.SystemKVDelete(kvdomains.SystemAccountIndex, accountIdIndexKVKey(accountID))
}
