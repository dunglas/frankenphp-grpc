package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/caddyserver/caddy/v2/caddyconfig/httpcaddyfile"
	"github.com/dunglas/frankenphp"
	caddyFrankenPHP "github.com/dunglas/frankenphp/caddy"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var w frankenphp.Workers
var maxCallDuration time.Duration
var callLogger *slog.Logger

func init() {
	caddy.RegisterModule(&Grpc{})
	httpcaddyfile.RegisterGlobalOption("grpc", parseGlobalOption)
}

var grpcServerFactory func() *grpc.Server

func RegisterGrpcServerFactory(f func() *grpc.Server) {
	grpcServerFactory = f
}

func HandleRequest(ctx context.Context, request any) (any, error) {
	if maxCallDuration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, maxCallDuration)
		defer cancel()
	}
	type result struct {
		response any
		err      error
	}
	done := make(chan result, 1)
	worker := w
	go func() {
		response, err := worker.SendMessage(ctx, request, nil)
		done <- result{response, err}
	}()
	contextError := func() (any, error) {
		if callLogger != nil {
			method, _ := grpc.Method(ctx)
			callLogger.LogAttrs(ctx, slog.LevelWarn, "PHP call abandoned", slog.String("method", method))
		}
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	select {
	case result := <-done:
		if ctx.Err() != nil && (result.err == nil && result.response == nil || errors.Is(result.err, context.Canceled) || errors.Is(result.err, context.DeadlineExceeded) || errors.Is(result.err, frankenphp.ErrMaxWaitTimeExceeded)) {
			return contextError()
		}
		return result.response, result.err
	case <-ctx.Done():
		return contextError()
	}
}

type Grpc struct {
	Address         string         `json:"address,omitempty"`
	NumThreads      int            `json:"num_threads,omitempty"`
	WorkerFileName  string         `json:"worker_file_name,omitempty"`
	Raw             bool           `json:"raw,omitempty"`
	MaxCallDuration caddy.Duration `json:"max_call_duration,omitempty"`

	ctx    caddy.Context
	logger *slog.Logger
	srv    *grpc.Server
}

// CaddyModule returns the Caddy module information.
func (Grpc) CaddyModule() caddy.ModuleInfo {
	return caddy.ModuleInfo{
		ID:  "grpc",
		New: func() caddy.Module { return new(Grpc) },
	}
}

func (g *Grpc) Provision(ctx caddy.Context) error {
	if g.MaxCallDuration < 0 {
		return fmt.Errorf("max_call_duration must not be negative")
	}
	maxCallDuration = time.Duration(g.MaxCallDuration)
	g.logger = ctx.Slogger()
	callLogger = g.logger
	g.ctx = ctx

	if g.Address == "" {
		g.Address = ":50051"
	}

	if g.NumThreads <= 0 {
		g.NumThreads = runtime.NumCPU()
	}

	if g.WorkerFileName == "" {
		g.WorkerFileName = "grpc-worker.php"
	}

	w = caddyFrankenPHP.RegisterWorkers("m#Grpc", g.WorkerFileName, g.NumThreads)

	return nil
}

func (g *Grpc) Start() error {
	address, err := caddy.ParseNetworkAddress(g.Address)
	if err != nil {
		return err
	}

	lnAny, err := address.Listen(g.ctx, 0, net.ListenConfig{})
	if err != nil {
		return err
	}

	ln := lnAny.(net.Listener)

	if g.Raw {
		if grpcServerFactory != nil {
			g.logger.LogAttrs(g.ctx, slog.LevelWarn, "raw mode ignores the registered gRPC server factory")
		}
		g.srv = grpc.NewServer(grpc.ForceServerCodec(rawCodec{}), grpc.UnknownServiceHandler(g.handleRaw))
	} else if grpcServerFactory == nil {
		return fmt.Errorf("no gRPC server factory registered")
	} else {
		g.srv = grpcServerFactory()
	}

	srv := g.srv
	go func() {
		if err := srv.Serve(ln); err != nil {
			g.logger.LogAttrs(g.ctx, slog.LevelError, "failed to start gRPC server", slog.Any("error", err))
		}
	}()

	g.logger.LogAttrs(g.ctx, slog.LevelInfo, "gRPC server started", slog.String("address", g.Address))

	return nil
}

func (g *Grpc) Stop() error {
	if g.srv != nil {
		g.srv.GracefulStop()
		g.srv = nil
	}

	return nil
}

func (g *Grpc) UnmarshalCaddyfile(d *caddyfile.Dispenser) error {
	for d.Next() {
		for d.NextBlock(0) {
			switch d.Val() {
			case "raw":
				g.Raw = true
			case "address":
				if !d.NextArg() {
					return d.ArgErr()
				}

				g.Address = d.Val()
			case "worker":
				if !d.NextArg() {
					return d.ArgErr()
				}

				g.WorkerFileName = d.Val()
			case "min_threads":
				if !d.NextArg() {
					return d.ArgErr()
				}

				t, err := strconv.Atoi(d.Val())
				if err != nil {
					return d.Errf("invalid min_threads value %q", d.Val())
				}
				if t < 0 {
					return d.Errf("min_threads must not be negative, got %q", d.Val())
				}
				g.NumThreads = t
			case "max_call_duration":
				if !d.NextArg() {
					return d.ArgErr()
				}
				duration, err := time.ParseDuration(d.Val())
				if err != nil || duration < 0 {
					return d.Errf("invalid max_call_duration value %q: expected a non-negative Go duration", d.Val())
				}
				g.MaxCallDuration = caddy.Duration(duration)
			default:
				return d.Errf(`unrecognized subdirective "%s"`, d.Val())
			}
		}
	}

	return nil
}

type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }
func (rawCodec) Marshal(v any) ([]byte, error) {
	data, ok := v.(*[]byte)
	if !ok || data == nil {
		return nil, fmt.Errorf("raw codec: expected non-nil *[]byte, got %T", v)
	}
	return *data, nil
}
func (rawCodec) Unmarshal(data []byte, v any) error {
	value, ok := v.(*[]byte)
	if !ok || value == nil {
		return fmt.Errorf("raw codec: expected non-nil *[]byte, got %T", v)
	}
	*value = append([]byte(nil), data...)
	return nil
}

func rawMetadata(value any, field string) (metadata.MD, error) {
	if list, ok := value.([]any); ok && len(list) == 0 {
		return nil, nil
	}
	array, ok := value.(frankenphp.AssociativeArray[any])
	if !ok {
		return nil, status.Errorf(codes.Internal, "invalid PHP %s: must be a map", field)
	}
	md := metadata.MD{}
	for key, raw := range array.Map {
		if key == "" || strings.HasPrefix(key, "grpc-") || key == "content-type" || key == "te" || key == "user-agent" || key == "content-length" || key == "connection" || key == "keep-alive" || key == "proxy-connection" || key == "transfer-encoding" || key == "upgrade" {
			return nil, status.Errorf(codes.Internal, "invalid PHP %s: reserved or empty key %q", field, key)
		}
		for _, c := range key {
			if !(c >= 'a' && c <= 'z') && !(c >= '0' && c <= '9') && c != '-' && c != '_' && c != '.' {
				return nil, status.Errorf(codes.Internal, "invalid PHP %s: invalid key %q", field, key)
			}
		}
		values, ok := raw.([]any)
		if !ok {
			values = []any{raw}
		}
		for _, value := range values {
			text, ok := value.(string)
			if !ok {
				return nil, status.Errorf(codes.Internal, "invalid PHP %s: value for %q must be a string or list of strings", field, key)
			}
			if !strings.HasSuffix(key, "-bin") {
				for _, c := range []byte(text) {
					if c < 0x20 || c > 0x7e {
						return nil, status.Errorf(codes.Internal, "invalid PHP %s: value for %q must be printable ASCII", field, key)
					}
				}
			}
			md[key] = append(md[key], text)
		}
	}
	return md, nil
}

func (g *Grpc) handleRaw(_ any, stream grpc.ServerStream) error {
	var body []byte
	if err := stream.RecvMsg(&body); err != nil {
		if err == io.EOF {
			return status.Error(codes.InvalidArgument, "missing request message")
		}
		return err
	}
	var extra []byte
	if err := stream.RecvMsg(&extra); err != io.EOF {
		if err != nil {
			return err
		}
		return status.Error(codes.Unimplemented, "streaming is not supported")
	}
	method, _ := grpc.MethodFromServerStream(stream)
	md, _ := metadata.FromIncomingContext(stream.Context())
	meta := make(map[string]any, len(md))
	for key, values := range md {
		list := make([]any, len(values))
		for i, value := range values {
			list[i] = value
		}
		meta[key] = list
	}
	response, err := HandleRequest(stream.Context(), map[string]any{
		"method": method, "metadata": meta, "body": string(body),
	})
	if err != nil {
		if code := status.Code(err); code == codes.Canceled || code == codes.DeadlineExceeded {
			return err
		}
		g.logger.LogAttrs(stream.Context(), slog.LevelError, "PHP worker failed", slog.String("method", method), slog.Any("error", err))
		if errors.Is(err, frankenphp.ErrNotRunning) || errors.Is(err, frankenphp.ErrMaxWaitTimeExceeded) {
			return status.Error(codes.Unavailable, "PHP worker unavailable")
		}
		return status.Error(codes.Internal, "PHP worker failed")
	}
	result, ok := response.(frankenphp.AssociativeArray[any])
	if !ok {
		g.logger.LogAttrs(stream.Context(), slog.LevelError, "invalid PHP response", slog.String("method", method), slog.String("type", fmt.Sprintf("%T", response)))
		return status.Error(codes.Internal, "invalid PHP response")
	}
	var headers, trailers metadata.MD
	for _, field := range []struct {
		name string
		md   *metadata.MD
	}{{"headers", &headers}, {"trailers", &trailers}} {
		if value, found := result.Map[field.name]; found {
			*field.md, err = rawMetadata(value, field.name)
			if err != nil {
				g.logger.LogAttrs(stream.Context(), slog.LevelError, "invalid PHP response metadata", slog.String("method", method), slog.String("field", field.name), slog.Any("error", err))
				return err
			}
		}
	}
	if len(headers) > 0 {
		if err := stream.SetHeader(headers); err != nil {
			g.logger.LogAttrs(stream.Context(), slog.LevelError, "failed to set response headers", slog.String("method", method), slog.Any("error", err))
			return status.Error(codes.Internal, "failed to set response headers")
		}
	}
	stream.SetTrailer(trailers)
	if rawError, found := result.Map["error"]; found {
		failure, ok := rawError.(frankenphp.AssociativeArray[any])
		if !ok {
			g.logger.LogAttrs(stream.Context(), slog.LevelError, "invalid PHP error", slog.String("method", method), slog.String("reason", "error must be an array"), slog.String("type", fmt.Sprintf("%T", rawError)))
			return status.Error(codes.Internal, "invalid PHP error")
		}
		code, codeOK := failure.Map["code"].(int64)
		message, messageOK := failure.Map["message"].(string)
		if !codeOK || !messageOK || code < 1 || code > 16 {
			g.logger.LogAttrs(stream.Context(), slog.LevelError, "invalid PHP error", slog.String("method", method), slog.String("reason", "code must be an integer from 1 to 16 and message must be a string"))
			return status.Error(codes.Internal, "invalid PHP error")
		}
		if rawStatus, found := failure.Map["status_bin"]; found {
			encoded, ok := rawStatus.(string)
			st := &statuspb.Status{}
			if !ok || proto.Unmarshal([]byte(encoded), st) != nil || st.Code != int32(code) || st.Message != message {
				g.logger.LogAttrs(stream.Context(), slog.LevelError, "invalid PHP status", slog.String("method", method), slog.String("reason", "status must be a valid serialized status matching code and message"))
				return status.Error(codes.Internal, "invalid PHP status")
			}
			return status.FromProto(st).Err()
		}
		return status.Error(codes.Code(code), message)
	}
	encoded, ok := result.Map["body"].(string)
	if !ok {
		g.logger.LogAttrs(stream.Context(), slog.LevelError, "invalid PHP response", slog.String("method", method), slog.String("reason", "body must be a string"), slog.String("type", fmt.Sprintf("%T", result.Map["body"])))
		return status.Error(codes.Internal, "invalid PHP response")
	}
	body = []byte(encoded)
	return stream.SendMsg(&body)
}

func parseGlobalOption(d *caddyfile.Dispenser, _ any) (any, error) {
	app := &Grpc{}
	if err := app.UnmarshalCaddyfile(d); err != nil {
		return nil, err
	}

	// tell Caddyfile adapter that this is the JSON for an app
	return httpcaddyfile.App{
		Name:  "grpc",
		Value: caddyconfig.JSON(app, nil),
	}, nil
}

// Interface guards
var (
	_ caddy.Module = (*Grpc)(nil)
	_ caddy.App    = (*Grpc)(nil)
)
