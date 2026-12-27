package vm

import (
	"errors"
	"fmt"
	"testing"

	"github.com/tronprotocol/go-tron/core/zksnark"
)

type customAsFatalStorageErr struct {
	match bool
}

func (e customAsFatalStorageErr) Error() string { return "custom as fatal storage" }

func (e customAsFatalStorageErr) As(target any) bool {
	if !e.match {
		return false
	}
	if dst, ok := target.(*FatalStorageError); ok {
		*dst = FatalStorageError{Err: errors.New("matched via As")}
		return true
	}
	return false
}

type customIsShieldedErr struct {
	target error
}

func (e customIsShieldedErr) Error() string        { return "custom is shielded" }
func (e customIsShieldedErr) Is(target error) bool { return target == e.target }

func TestIsFatalStorageErrorParityAndZeroAlloc(t *testing.T) {
	baseStorageErr := FatalStorageError{Err: errors.New("corrupt row")}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "revert", err: ErrExecutionReverted, want: false},
		{name: "out_of_energy", err: ErrOutOfEnergy, want: false},
		{name: "invalid_jump", err: newInvalidJumpError(42), want: false},
		{name: "direct", err: baseStorageErr, want: true},
		{name: "wrapped_single", err: fmt.Errorf("wrap: %w", baseStorageErr), want: true},
		{name: "wrapped_double", err: fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", baseStorageErr)), want: true},
		{name: "joined_hit", err: errors.Join(ErrOutOfEnergy, baseStorageErr), want: true},
		{name: "joined_miss", err: errors.Join(ErrOutOfEnergy, ErrExecutionReverted), want: false},
		{name: "custom_as_hit", err: customAsFatalStorageErr{match: true}, want: true},
		{name: "custom_as_miss", err: customAsFatalStorageErr{match: false}, want: false},
		{name: "pointer_to_non_fatal_inner", err: &FatalStorageError{Err: errors.New("inner")}, want: false},
		{name: "pointer_wrapping_fatal_inner", err: &FatalStorageError{Err: baseStorageErr}, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdTarget FatalStorageError
			stdWant := errors.As(tc.err, &stdTarget)
			if stdWant != tc.want {
				t.Fatalf("test case expectation disagrees with errors.As: want=%v errors.As=%v", tc.want, stdWant)
			}
			if got := IsFatalStorageError(tc.err); got != tc.want {
				t.Fatalf("IsFatalStorageError(%T) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}

	// Verify zero heap allocations on all hot paths (nil, ordinary VM errors,
	// direct and single-wrapped FatalStorageError).
	zeroAllocCases := []struct {
		name string
		err  error
	}{
		{"nil", nil},
		{"revert", ErrExecutionReverted},
		{"out_of_energy", ErrOutOfEnergy},
		{"invalid_jump", newInvalidJumpError(7)},
		{"direct_fatal", baseStorageErr},
		{"wrapped_fatal", fmt.Errorf("wrap: %w", baseStorageErr)},
	}
	for _, tc := range zeroAllocCases {
		allocs := testing.AllocsPerRun(200, func() {
			_ = IsFatalStorageError(tc.err)
			_ = IsShieldedBackendUnavailableError(tc.err)
			_ = isFatalVMError(tc.err)
		})
		if allocs != 0 {
			t.Fatalf("%s: expected 0 allocs/op, got %v", tc.name, allocs)
		}
	}
}

func TestIsShieldedAndFatalVMErrorParity(t *testing.T) {
	cases := []struct {
		name         string
		err          error
		wantShielded bool
		wantFatalVM  bool
	}{
		{"nil", nil, false, false},
		{"revert", ErrExecutionReverted, false, false},
		{"ooe", ErrOutOfEnergy, false, false},
		{"timeout", ErrAlreadyTimeOut, false, true},
		{"wrapped_timeout", fmt.Errorf("wrap: %w", ErrAlreadyTimeOut), false, true},
		{"jvm_stack", ErrJVMStackOverflow, false, true},
		{"precompile_oom", ErrPrecompileJVMOOM, false, true},
		{"shielded_direct", zksnark.ErrProofParamsUnavailable, true, true},
		{"shielded_wrapped", fmt.Errorf("wrap: %w", zksnark.ErrPedersenUnimplemented), true, true},
		{"shielded_joined", errors.Join(ErrExecutionReverted, zksnark.ErrProofVerificationUnavailable), true, true},
		{"shielded_custom_is", customIsShieldedErr{target: zksnark.ErrProofParamsUnavailable}, true, true},
		{"fatal_storage", WrapFatalStorageError(errors.New("io error")), false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsShieldedBackendUnavailableError(tc.err); got != tc.wantShielded {
				t.Fatalf("IsShieldedBackendUnavailableError = %v, want %v", got, tc.wantShielded)
			}
			if got := isFatalVMError(tc.err); got != tc.wantFatalVM {
				t.Fatalf("isFatalVMError = %v, want %v", got, tc.wantFatalVM)
			}
		})
	}
}

func BenchmarkIsFatalVMErrorHotPath(b *testing.B) {
	errs := []error{nil, ErrExecutionReverted, ErrOutOfEnergy}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if isFatalVMError(errs[i%len(errs)]) {
			b.Fatal("unexpected fatal error")
		}
	}
}
