//go:build !amd64

package muhash3072

const hasFastMul24 = false

func mul24Fast(z *[48]uint64, a, b *[24]uint64) {
	mul24Generic(z, a, b)
}
