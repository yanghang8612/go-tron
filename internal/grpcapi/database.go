package grpcapi

import (
	"context"

	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/internal/tronapi"
	apipb "github.com/tronprotocol/go-tron/proto/api"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// DatabaseServer implements the gRPC protocol.Database service
// (GetBlockReference, GetDynamicProperties, GetNowBlock, GetBlockByNum),
// mirroring java-tron's RpcApiService.DatabaseApi.
type DatabaseServer struct {
	apipb.UnimplementedDatabaseServer
	backend tronapi.Backend
	solid   bool
}

// NewDatabaseServer creates a DatabaseServer backed by backend.
func NewDatabaseServer(backend tronapi.Backend) *DatabaseServer {
	return &DatabaseServer{backend: backend}
}

func NewSolidityDatabaseServer(backend tronapi.Backend) *DatabaseServer {
	return &DatabaseServer{backend: backend, solid: true}
}

func (d *DatabaseServer) current() (*types.Block, error) {
	if !d.solid {
		return d.backend.CurrentBlock(), nil
	}
	props, err := d.GetDynamicProperties(context.Background(), nil)
	if err != nil {
		return nil, err
	}
	b, err := d.backend.GetBlockByNumber(uint64(props.LastSolidityBlockNum))
	if err != nil && !blockLookupNotFound(err) {
		return nil, grpcBackendError(err)
	}
	if b != nil && b.Number() != uint64(props.LastSolidityBlockNum) {
		return nil, nil
	}
	return b, nil
}

func (d *DatabaseServer) GetBlockReference(_ context.Context, _ *apipb.EmptyMessage) (*apipb.BlockReference, error) {
	block, err := d.current()
	if err != nil {
		return nil, err
	}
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
			return nil, grpcBackendError(err)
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
	block, err := d.current()
	if err != nil {
		return nil, err
	}
	if block == nil {
		return &corepb.Block{}, nil
	}
	return types.NormalizeJavaBlockProto(block.Proto()), nil
}

func (d *DatabaseServer) GetBlockByNum(_ context.Context, in *apipb.NumberMessage) (*corepb.Block, error) {
	if in == nil {
		return &corepb.Block{}, nil
	}
	if in.Num < 0 {
		return &corepb.Block{}, nil
	}
	if d.solid {
		props, err := d.GetDynamicProperties(context.Background(), nil)
		if err != nil {
			return nil, err
		}
		if in.Num > props.LastSolidityBlockNum {
			return &corepb.Block{}, nil
		}
	}
	block, err := d.backend.GetBlockByNumber(uint64(in.Num))
	if err != nil {
		if blockLookupNotFound(err) {
			return &corepb.Block{}, nil
		}
		return nil, grpcBackendError(err)
	}
	if block == nil || d.solid && block.Number() != uint64(in.Num) {
		return &corepb.Block{}, nil
	}
	return types.NormalizeJavaBlockProto(block.Proto()), nil
}
