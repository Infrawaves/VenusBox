//go:build linux

package server

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/layerstore"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
)

// pmemRefusal is the create answer for a pmem failure (W0 K10), or nil when err is not one,
// in which case the create fails as before. Only metadata with a pmem field and the pmem code
// produce these errors, so a template without layers never gets here.
//
// Bad metadata, a missing team layer and a corrupt one are the same on every node and are
// refused for good. A platform layer missing on this node may be present on another, so that
// one is a plain Unavailable and placement tries another node.
func pmemRefusal(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, layerstore.ErrLayerCorrupt):
		return createRefused(ctx, codes.DataLoss, "%s", err.Error())
	case metadata.IsPmemDecodeError(err),
		errors.Is(err, metadata.ErrInvalidPmemLayout),
		errors.Is(err, sandbox.ErrPmemBuildIDMismatch),
		errors.Is(err, layerstore.ErrLayerNotFound):
		return createRefused(ctx, codes.FailedPrecondition, "%s", err.Error())
	case errors.Is(err, layerstore.ErrLayerUnavailable):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return nil
	}
}
