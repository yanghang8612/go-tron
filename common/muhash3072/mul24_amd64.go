//go:build amd64

package muhash3072

import "golang.org/x/sys/cpu"

var hasFastMul24 = cpu.X86.HasBMI2 && cpu.X86.HasADX

//go:noescape
func mul24ADXAsm(z *[48]uint64, a, b *[24]uint64)

func mul24Fast(z *[48]uint64, a, b *[24]uint64) {
	if hasFastMul24 {
		mul24ADXAsm(z, a, b)
		return
	}
	mul24Generic(z, a, b)
}
