package rawdb

type cachedNoCopyKeyPartsReader interface {
	GetNoCopyCachedKeyParts(first, second []byte) ([]byte, error)
}

type cachedNoCopyKeyPartsViewer interface {
	ViewNoCopyCachedKeyParts(first, second []byte, fn func(value []byte, stable bool) error) (bool, error)
}

type keyPartsWriter interface {
	PutKeyParts(first, second, value []byte) error
	DeleteKeyParts(first, second []byte) error
}

// keyPartsOwnedValueWriter is the narrow layered-store extension used when a
// caller has just encoded a value and can transfer its backing bytes. Ordinary
// Put/PutKeyParts retain their defensive-copy contract; this method may retain
// value directly, and the caller must not mutate it after the call.
type keyPartsOwnedValueWriter interface {
	PutKeyPartsOwnedValue(first, second, value []byte) error
}
