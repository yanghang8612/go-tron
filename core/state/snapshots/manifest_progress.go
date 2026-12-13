package snapshots

import (
	"fmt"
	"os"
	"path/filepath"
)

// Captured with the exact validated file observation. Decoded strings own
// their storage; only a publisher's retained entry carries extra capacity.
type manifestProgressEvidence struct {
	validUTF8   bool
	stringSlack uint64
}

// The only mutations allowed here are monotonic progress fields. The production
// loader authenticates the complete current file and validates its catalog.
// Sharing that immutable catalog avoids cloning/sorting/revalidating it; this
// private generation never escapes to an API that permits caller mutation.
func updateManifestPruneProgress(dir string, blockNum, txNum, indexBlock uint64) error {
	return updateManifestPruneProgressWithSync(dir, blockNum, txNum, indexBlock, syncSnapshotDir)
}

// An explicit operation dependency permits fault tests without mutable hooks.
func updateManifestPruneProgressWithSync(dir string, blockNum, txNum, indexBlock uint64, syncDir func(string) error) error {
	if dir == "" {
		return nil
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()
	guard, err := captureManifestRootBindingGuard(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	canonRoot := guard.canonRoot
	manifestPath := filepath.Join(canonRoot, ManifestFile)
	manifestBeforeInfo, statErr := os.Lstat(manifestPath)
	if os.IsNotExist(statErr) {
		return nil
	}
	if statErr != nil {
		return statErr
	}
	if !manifestBeforeInfo.Mode().IsRegular() {
		return fmt.Errorf("snapshots: production manifest %q is not a regular file", manifestPath)
	}
	manifestBeforeFP := snapshotFileFingerprint(manifestBeforeInfo)

	var evidence manifestProgressEvidence
	prior, err := loadManifestFileMode(canonRoot, true, true, &evidence)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	manifestAfterInfo, afterErr := os.Lstat(manifestPath)
	if afterErr != nil || !manifestAfterInfo.Mode().IsRegular() || !snapshotFileIdentityMatches(manifestBeforeFP, snapshotFileFingerprint(manifestAfterInfo)) {
		return fmt.Errorf("%w: production manifest %q changed during progress read", errPendingOutputPhysicalCheck, manifestPath)
	}
	guard.bindings = append(guard.bindings, verifiedPhysicalRefBinding{
		relPath:  ManifestFile,
		normRel:  ManifestFile,
		physPath: manifestPath,
		fp:       snapshotFileFingerprint(manifestAfterInfo),
	})
	if err := guard.revalidate(); err != nil {
		return err
	}

	progress := Progress{}
	if prior.Progress != nil {
		progress = *prior.Progress
	}
	next := progress
	next.HotPruneBlockNum = max(next.HotPruneBlockNum, blockNum)
	next.HotPruneTxNum = max(next.HotPruneTxNum, txNum)
	next.StateChangeIndexPruneBlockNum = max(next.StateChangeIndexPruneBlockNum, indexBlock)
	if next == progress {
		// A previous rename may have succeeded before directory fsync failed.
		// Reconfirm durability even when current bytes already contain this cursor.
		if err := syncDir(canonRoot); err != nil {
			return err
		}
		return guard.revalidate()
	}
	// Cache admission is not part of validation or ownership. An over-budget
	// decode is still a private immutable catalog. Use the normal publisher
	// for disabled caching, legacy headers and noncanonical UTF-8 input.
	if !evidence.validUTF8 || prior.Generation == 0 || prior.PublishedUnix == 0 {
		owned := cloneDecodedManifest(prior)
		owned.Progress = &next
		return publishManifestLockedWithSyncModeAndGuard(dir, owned, syncDir, false, guard)
	}
	m := *prior
	m.Progress = &next
	// The old lookup is valid for exactly these unchanged catalogs.
	data, err := marshalManifestJSON(&m)
	if err != nil {
		return err
	}
	if err := writeManifestBytesWithSyncAndGuard(dir, data, syncDir, guard); err != nil {
		return err
	}
	rememberManifestProgress(data, &m, evidence.stringSlack)
	return nil
}

// Unlike public publication, m and every catalog it references are already
// immutable owned generations. No caller owns these containers or strings.
func rememberManifestProgress(data []byte, m *Manifest, stringSlack uint64) {
	budget, err := manifestCacheConfiguredBudget()
	if err != nil {
		return
	}
	c := &loadedManifestCache
	c.mu.Lock()
	defer c.mu.Unlock()
	c.revision++
	c.resizeLocked(budget)
	charge := manifestCacheChargeWithStringSlack(data, m, stringSlack)
	manifestCacheCandidate.Update(manifestCacheMetricBytes(charge))
	if budget == 0 || charge > budget {
		c.clearLocked()
		if budget != 0 {
			manifestCacheBypasses.Inc(1)
			manifestCacheRejections.Inc(1)
			manifestCacheRejectedCharge.Update(manifestCacheMetricBytes(charge))
		}
		manifestCachePublicationBypasses.Inc(1)
		return
	}
	c.data, c.manifest, c.productionErr, c.charge = data, m, nil, charge
	c.publication = true
	c.stringSlack = stringSlack
	manifestCacheResident.Update(int64(charge))
	manifestCacheHeadroom.Update(int64(budget - charge))
	manifestCachePublicationSeeds.Inc(1)
}
