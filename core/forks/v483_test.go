package forks

import "testing"

func TestV483_NetworkVersionRates(t *testing.T) {
	if got := Version483(false); got != 40 {
		t.Fatalf("Version483(mainnet) = %d, want 40", got)
	}
	if got := Version483(true); got != 41 {
		t.Fatalf("Version483(nile) = %d, want 41", got)
	}
	if vp, ok := lookupNetworkVersion(40, false); !ok || vp.HardForkRate != 80 {
		t.Fatalf("mainnet v40 = (%+v, %v), want HardForkRate=80", vp, ok)
	}
	if vp, ok := lookupNetworkVersion(40, true); !ok || vp.HardForkRate != 70 {
		t.Fatalf("nile v40 = (%+v, %v), want HardForkRate=70", vp, ok)
	}
	if vp, ok := lookupNetworkVersion(41, true); !ok || vp.HardForkRate != 80 {
		t.Fatalf("nile v41 = (%+v, %v), want HardForkRate=80", vp, ok)
	}
}
