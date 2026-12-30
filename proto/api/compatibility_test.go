package api

import (
	"testing"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestProtocolSchemaCompatibility(t *testing.T) {
	for _, name := range []protoreflect.Name{"WalletExtension", "Monitor"} {
		s := File_api_api_proto.Services().ByName(name)
		if s == nil || !s.Options().(*descriptorpb.ServiceOptions).GetDeprecated() {
			t.Errorf("missing deprecated service %s", name)
		}
	}
	if !(&corepb.MetricsInfo{}).ProtoReflect().Descriptor().Options().(*descriptorpb.MessageOptions).GetDeprecated() {
		t.Error("MetricsInfo must be deprecated")
	}
	for _, name := range []protoreflect.Name{"IvkDecryptTRC20Parameters", "OvkDecryptTRC20Parameters"} {
		f := File_api_api_proto.Messages().ByName(name).Fields().ByName("events")
		if f == nil || !f.Options().(*descriptorpb.FieldOptions).GetDeprecated() {
			t.Errorf("%s.events must be deprecated", name)
		}
	}
	if (&CanDelegatedMaxSizeRequestMessage{}).ProtoReflect().Descriptor().Fields().ByName("pq_scheme").Number() != 3 || len(WalletExtension_ServiceDesc.Methods) != 4 || len(TronZksnark_ServiceDesc.Methods) != 1 {
		t.Fatal("incompatible API bindings")
	}
}
