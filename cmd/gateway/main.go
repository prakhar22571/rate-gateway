package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"

	"rate-gateway/api"
	"rate-gateway/internal/config"
	"rate-gateway/internal/grpcserver"
	"rate-gateway/internal/limiter"
	"rate-gateway/internal/proxy"
	"rate-gateway/internal/telemetry"
)

func main() {
	configPath := flag.String("config", "config.yaml", "path to gateway config")
	httpAddr := flag.String("http-addr", ":8080", "HTTP proxy listen address")
	grpcAddr := flag.String("grpc-addr", ":9090", "gRPC rate limiter listen address")
	redisAddr := flag.String("redis-addr", "localhost:6379", "Redis address for limiter state")
	flag.Parse()

	shutdownTracing, err := telemetry.SetupTracing()
	if err != nil {
		log.Fatalf("setting up tracing: %v", err)
	}
	defer func() {
		if err := shutdownTracing(context.Background()); err != nil {
			log.Printf("shutting down tracing: %v", err)
		}
	}()

	watcher, err := config.Watch(*configPath)
	if err != nil {
		log.Fatalf("loading config: %v", err)
	}
	defer func() {
		if err := watcher.Close(); err != nil {
			log.Printf("closing config watcher: %v", err)
		}
	}()

	redisClient := redis.NewClient(&redis.Options{Addr: *redisAddr})

	lim, err := limiter.New(context.Background(), redisClient, config.AlgorithmTokenBucket)
	if err != nil {
		log.Fatalf("initializing limiter: %v", err)
	}

	grpcLis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("listening on %s: %v", *grpcAddr, err)
	}
	grpcSrv := grpc.NewServer()
	api.RegisterRateLimiterServer(grpcSrv, grpcserver.New(watcher, lim))
	go func() {
		log.Printf("gRPC rate limiter listening on %s", *grpcAddr)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			log.Fatalf("gRPC server: %v", err)
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("/metrics", telemetry.MetricsHandler())
	mux.Handle("/", proxy.New(watcher, lim, redisClient, 5, 30*time.Second))

	log.Printf("HTTP proxy listening on %s", *httpAddr)
	if err := http.ListenAndServe(*httpAddr, mux); err != nil {
		log.Fatalf("HTTP server: %v", err)
	}
}
