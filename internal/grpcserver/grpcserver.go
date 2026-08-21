package grpcserver

import (
	"context"
	"strings"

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
	cfg := s.routes.Current()

	var route *config.Route
	for i := range cfg.Routes {
		if strings.HasPrefix(req.Route, cfg.Routes[i].Path) {
			route = &cfg.Routes[i]
			break
		}
	}
	if route == nil {
		return nil, status.Errorf(codes.NotFound, "no route configured for %q", req.Route)
	}

	limit := limiter.Limit{Requests: route.Limit.Requests, Window: route.Limit.Window}
	key := route.Path
	if req.Key != "" {
		key = route.Path + ":" + req.Key
		if l, ok := route.APIKeyLimits[req.Key]; ok {
			limit = limiter.Limit{Requests: l.Requests, Window: l.Window}
		}
	}

	allowed, err := s.limiter.Allow(ctx, key, limit)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "checking rate limit: %v", err)
	}

	resp := &api.CheckResponse{Allowed: allowed}
	if !allowed {
		resp.RetryAfter = durationpb.New(limit.Window)
	}
	return resp, nil
}
