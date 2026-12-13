package grpcapi

import (
	"context"

	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DatabaseServer implements the gRPC protocol.Database service
// (GetBlockReference, GetDynamicProperties, GetNowBlock, GetBlockByNum),
// mirroring java-tron's RpcApiService.DatabaseApi.
type DatabaseServer struct {
	apipb.UnimplementedDatabaseServer
	backend tronapi.Backend
}

// NewDatabaseServer creates a DatabaseServer backed by backend.
func NewDatabaseServer(backend tronapi.Backend) *DatabaseServer {
	return &DatabaseServer{backend: backend}
}

func (d *DatabaseServer) GetBlockReference(_ context.Context, _ *apipb.EmptyMessage) (*apipb.BlockReference, error) {
	block := d.backend.CurrentBlock()
	if block == nil {
		return &apipb.BlockReference{}, nil
	}
	return &apipb.BlockReference{
		BlockNum:  int64(block.Number()),
		BlockHash: types.CanonicalJavaBlockHash(block).Bytes(),
	}, nil
}

type strictSolidifiedBlockBackend interface {
	SolidifiedBlockNumStrict() (uint64, error)
}

func (d *DatabaseServer) GetDynamicProperties(_ context.Context, _ *apipb.EmptyMessage) (*corepb.DynamicProperties, error) {
	if sb, ok := d.backend.(strictSolidifiedBlockBackend); ok {
		n, err := sb.SolidifiedBlockNumStrict()
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		return &corepb.DynamicProperties{
			LastSolidityBlockNum: int64(n),
		}, nil
	}
	return &corepb.DynamicProperties{
		LastSolidityBlockNum: int64(d.backend.SolidifiedBlockNum()),
	}, nil
}

func (d *DatabaseServer) GetNowBlock(_ context.Context, _ *apipb.EmptyMessage) (*corepb.Block, error) {
	block := d.backend.CurrentBlock()
	if block == nil {
		return nil, status.Error(codes.NotFound, "no current block")
	}
	return types.NormalizeJavaBlockProto(block.Proto()), nil
}

func (d *DatabaseServer) GetBlockByNum(_ context.Context, in *apipb.NumberMessage) (*corepb.Block, error) {
	if in == nil {
		return nil, status.Error(codes.InvalidArgument, "request required")
	}
	if in.Num < 0 {
		return nil, status.Error(codes.InvalidArgument, "block number must be non-negative")
	}
	block, err := d.backend.GetBlockByNumber(uint64(in.Num))
	if err != nil {
		return nil, grpcBlockLookupError(err, "block not found")
	}
	if block == nil {
		return nil, status.Error(codes.NotFound, "block not found")
	}
	return types.NormalizeJavaBlockProto(block.Proto()), nil
}
