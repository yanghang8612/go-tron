//go:build sapling && !cgo

package zksnark

// Compiling with -tags=sapling requires CGO_ENABLED=1 because the Sapling
// backend links third_party/librustzcash via cgo.
var _ = saplingBuildTagRequiresCGOEnabled1
