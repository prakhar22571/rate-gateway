package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// SetupTracing installs a stdout-exporting TracerProvider as the global
// otel provider. There's no collector in this project yet, so stdout is
// the simplest way to make spans created via otel.Tracer(...) actually
// observable instead of silently going to the no-op default provider.
func SetupTracing() (shutdown func(context.Context) error, err error) {
	exporter, err := stdouttrace.New()
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exporter))
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}
