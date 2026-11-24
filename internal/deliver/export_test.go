package deliver

import (
	"context"

	"github.com/flexer2006/hopper/internal/dispatch"
)

func (s *Service) PublishIntent(ctx context.Context, in *dispatch.Intent) {
	s.publishIntent(ctx, in)
}
