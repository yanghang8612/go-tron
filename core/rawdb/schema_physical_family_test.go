package rawdb

import "testing"

func TestClassifyPhysicalKeyString(t *testing.T) {
	tests := []struct {
		key  string
		want PhysicalKeyFamily
	}{
		{"state-commitment-branch-v1-\x01\x02", PhysicalKeyFamilyCommitment},
		{"state-commitment-branch-delta-v1-\x00\x00\x00\x00\x00\x00\x00\x01\x01\x02", PhysicalKeyFamilyCommitment},
		{"state-commitment-branch-base-v1", PhysicalKeyFamilyCommitment},
		{"state-commitment-branch-rotation-v1", PhysicalKeyFamilyCommitment},
		{"state-commitment-domain-v1-root", PhysicalKeyFamilyCommitment},
		{"state-account-latest-v1-owner", PhysicalKeyFamilyAccountLatest},
		{"kv3-owner", PhysicalKeyFamilyKVLatest},
		{"state-kv-generation-v2-owner", PhysicalKeyFamilyKVGeneration},
		{"state-code-v1-hash", PhysicalKeyFamilyStateCode},
		{"sp1-owner-gen-slot", PhysicalKeyFamilyStoragePreimage},
		{"state-tx-range-v1-row", PhysicalKeyFamilyStateTxRange},
		{"state-changeset-v2-row", PhysicalKeyFamilyStateChangeSet},
		{"state-change-posting-v3-row", PhysicalKeyFamilyStateChangeIndex},
		{"state-change-keys-v3-row", PhysicalKeyFamilyStateChangeIndex},
		{"sync-staged-block-v1-row", PhysicalKeyFamilyStagedBody},
		{"b-row", PhysicalKeyFamilyBlockBody},
		{"tx-hash", PhysicalKeyFamilyTransactionIndex},
		{"ti-hash", PhysicalKeyFamilyTransactionHistory},
		{"tib-height", PhysicalKeyFamilyTransactionHistory},
		{"LastBlock", PhysicalKeyFamilyChainMetadata},
		{"execution-safety-incident-v1", PhysicalKeyFamilyChainMetadata},
		{"execution-safety-qualified-v1", PhysicalKeyFamilyChainMetadata},
		{"tps-\x27\xed", PhysicalKeyFamilyChainMetadata},
		{"stage-progress-v1-Finish", PhysicalKeyFamilyChainMetadata},
		{"dp-energy_fee", PhysicalKeyFamilyOther},
	}
	for _, test := range tests {
		if got := ClassifyPhysicalKeyString(test.key); got != test.want {
			t.Fatalf("classify %q = %s, want %s", test.key, PhysicalKeyFamilyName(got), PhysicalKeyFamilyName(test.want))
		}
	}
}

func TestPhysicalKeyFamilyNamesAreUnique(t *testing.T) {
	seen := make(map[string]PhysicalKeyFamily, PhysicalKeyFamilyCount)
	for family := PhysicalKeyFamily(0); family < PhysicalKeyFamilyCount; family++ {
		name := PhysicalKeyFamilyName(family)
		if previous, ok := seen[name]; ok {
			t.Fatalf("families %d and %d share metric name %q", previous, family, name)
		}
		seen[name] = family
	}
}
