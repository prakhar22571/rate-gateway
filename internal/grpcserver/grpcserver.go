package grpcserver

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"rate-gateway/api"
	"rate-gateway/internal/config"
	"rate-gateway/internal/limiter"
)

// Server implements the RateLimiter gRPC service on top of the same
// limiter.Limiter the HTTP proxy uses, so both paths share one source of
// truth for limiting state instead of tracking usage separately.
type Server struct {
	api.UnimplementedRateLimiterServer
	routes  *config.Watcher
	limiter limiter.Limiter
}

func New(routes *config.Watcher, lim limiter.Limiter) *Server {
	return &Server{routes: routes, limiter: lim}
}

func (s *Server) Check(ctx context.Context, req *api.CheckRequest) (*api.CheckResponse, error) {
	route, key, limit := s.routes.Current().Match(req.Route, req.Key)
	if route == nil {
		return nil, status.Errorf(codes.NotFound, "no route configured for %q", req.Route)
	}

	allowed, err := s.limiter.Allow(ctx, route.Algorithm, key, limit)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "checking rate limit: %v", err)
	}

	resp := &api.CheckResponse{Allowed: allowed}
	if !allowed {
		resp.RetryAfter = durationpb.New(limit.Window)
	}
	return resp, nil
}
