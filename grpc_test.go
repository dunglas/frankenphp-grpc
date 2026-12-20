package grpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/dunglas/frankenphp"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestStartAndGracefulStop(t *testing.T) {
	original := grpcServerFactory
	t.Cleanup(func() { grpcServerFactory = original })
	called := false
	grpcServerFactory = func() *grpc.Server { called = true; return grpc.NewServer() }
	var logs bytes.Buffer
	g := &Grpc{Address: "localhost:0", Raw: true, ctx: caddy.Context{Context: context.Background()}, logger: slog.New(slog.NewTextHandler(&logs, nil))}
	if err := g.Start(); err != nil {
		t.Fatal(err)
	}
	if called || !strings.Contains(logs.String(), "WARN") || !strings.Contains(logs.String(), "raw mode ignores") {
		t.Fatalf("factory called = %v, logs = %q", called, logs.String())
	}
	if g.srv == nil {
		t.Fatal("Start did not retain the server")
	}
	if err := g.Stop(); err != nil {
		t.Fatal(err)
	}

	started, release := make(chan struct{}), make(chan struct{})
	lis := bufconn.Listen(1024 * 1024)
	srv := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		close(started)
		<-release
		return stream.SendMsg(&emptypb.Empty{})
	}))
	go srv.Serve(lis)
	g.srv = srv
	conn, err := grpc.NewClient("passthrough:///bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		return lis.Dial()
	}), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	call := make(chan error, 1)
	go func() { call <- conn.Invoke(ctx, "/test.Service/Call", &emptypb.Empty{}, &emptypb.Empty{}) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stopped := make(chan error, 1)
	go func() { stopped <- g.Stop() }()
	select {
	case err := <-stopped:
		t.Fatalf("Stop returned before the call finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-call; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if g.srv != nil {
		t.Fatal("Stop did not clear the server")
	}
	t.Log("Stop waited for the in-flight call to complete")
}

func TestInvalidMinThreads(t *testing.T) {
	for _, value := range []string{"nope", "0", "-1", "1"} {
		t.Run(value, func(t *testing.T) {
			g := &Grpc{}
			err := g.UnmarshalCaddyfile(caddyfile.NewTestDispenser("grpc {\n min_threads " + value + "\n}"))
			if value == "0" || value == "1" {
				want := 0
				if value == "1" {
					want = 1
				}
				if err != nil || g.NumThreads != want {
					t.Fatalf("expected %d threads, got %d, %v", want, g.NumThreads, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), value) {
				t.Fatalf("expected error naming the invalid value, got %v", err)
			}
		})
	}
}

func TestMaxCallDurationConfig(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  time.Duration
		valid bool
	}{{"0", 0, true}, {"3s", 3 * time.Second, true}, {"-1s", 0, false}, {"bad", 0, false}} {
		t.Run(tc.value, func(t *testing.T) {
			g := &Grpc{}
			err := g.UnmarshalCaddyfile(caddyfile.NewTestDispenser("grpc {\n max_call_duration " + tc.value + "\n}"))
			if tc.valid && (err != nil || time.Duration(g.MaxCallDuration) != tc.want) {
				t.Fatalf("duration = %v, err = %v", g.MaxCallDuration, err)
			}
			if !tc.valid && (err == nil || !strings.Contains(err.Error(), tc.value)) {
				t.Fatalf("expected error naming invalid value, got %v", err)
			}
		})
	}
}

func TestProvisionRejectsNegativeMaxCallDuration(t *testing.T) {
	g := &Grpc{MaxCallDuration: caddy.Duration(-time.Second)}
	if err := g.Provision(caddy.Context{}); err == nil || !strings.Contains(err.Error(), "max_call_duration") {
		t.Fatalf("got %v, want max_call_duration error", err)
	}
}

type blockingWorkers struct {
	started  chan struct{}
	release  chan struct{}
	finished chan struct{}
}

func (f blockingWorkers) SendRequest(http.ResponseWriter, *http.Request) error { return nil }
func (f blockingWorkers) SendMessage(context.Context, any, http.ResponseWriter) (any, error) {
	close(f.started)
	<-f.release
	close(f.finished)
	return "ok", nil
}
func (f blockingWorkers) NumThreads() int { return 1 }

func TestHandleRequestBound(t *testing.T) {
	original, duration := w, maxCallDuration
	t.Cleanup(func() { w, maxCallDuration = original, duration })
	for _, tc := range []struct {
		name     string
		duration time.Duration
		cancel   bool
		code     codes.Code
	}{
		{"deadline", 30 * time.Millisecond, false, codes.DeadlineExceeded},
		{"cancel", 0, true, codes.Canceled},
		{"unbounded", 0, false, codes.OK},
		{"quick", time.Second, false, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			worker := blockingWorkers{make(chan struct{}), make(chan struct{}), make(chan struct{})}
			w, maxCallDuration = worker, tc.duration
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := make(chan error, 1)
			start := time.Now()
			go func() {
				value, err := HandleRequest(ctx, nil)
				if err == nil && value != "ok" {
					err = fmt.Errorf("unexpected response %v", value)
				}
				result <- err
			}()
			<-worker.started
			if tc.cancel {
				cancel()
			}
			if tc.name == "unbounded" {
				select {
				case err := <-result:
					t.Fatalf("unbounded call returned early: %v", err)
				case <-time.After(50 * time.Millisecond):
				}
			}
			if tc.code == codes.OK {
				close(worker.release)
			}
			select {
			case err := <-result:
				if status.Code(err) != tc.code {
					t.Fatalf("got %v, want %v", err, tc.code)
				}
				if tc.name == "deadline" && time.Since(start) < tc.duration {
					t.Fatal("deadline returned early")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("call did not return")
			}
			if tc.code != codes.OK {
				close(worker.release)
			}
			select {
			case <-worker.finished:
			case <-time.After(time.Second):
				t.Fatal("worker did not finish")
			}
		})
	}
}

type queuedWorkers struct{ finished chan struct{} }

func (f queuedWorkers) SendRequest(http.ResponseWriter, *http.Request) error { return nil }
func (f queuedWorkers) SendMessage(ctx context.Context, _ any, _ http.ResponseWriter) (any, error) {
	<-ctx.Done()
	close(f.finished)
	return nil, nil
}
func (f queuedWorkers) NumThreads() int { return 1 }

func TestHandleRequestQueuedCancellation(t *testing.T) {
	original, duration := w, maxCallDuration
	t.Cleanup(func() { w, maxCallDuration = original, duration })
	maxCallDuration = 0
	for _, tc := range []struct {
		name    string
		context func() (context.Context, context.CancelFunc)
		code    codes.Code
	}{
		{"cancel", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}, codes.Canceled},
		{"deadline", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}, codes.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := 0; i < 50; i++ {
				worker := queuedWorkers{make(chan struct{})}
				w = worker
				ctx, cancel := tc.context()
				_, err := HandleRequest(ctx, nil)
				cancel()
				if status.Code(err) != tc.code {
					t.Fatalf("iteration %d: got %v, want %v", i, err, tc.code)
				}
				select {
				case <-worker.finished:
				case <-time.After(2 * time.Second):
					t.Fatal("queued worker did not return")
				}
			}
		})
	}
}

type cancelOnErrContext struct {
	context.Context
	cancel context.CancelFunc
}

func (c cancelOnErrContext) Err() error {
	c.cancel()
	return c.Context.Err()
}

func TestHandleRequestErrorPrecedence(t *testing.T) {
	original, duration := w, maxCallDuration
	t.Cleanup(func() { w, maxCallDuration = original, duration })
	maxCallDuration = 0
	applicationError := status.Error(codes.InvalidArgument, "application error")
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"application", applicationError, codes.InvalidArgument},
		{"nil reply", nil, codes.Canceled},
		{"context canceled", fmt.Errorf("wrapped: %w", context.Canceled), codes.Canceled},
		{"context deadline", fmt.Errorf("wrapped: %w", context.DeadlineExceeded), codes.Canceled},
		{"queue timeout", fmt.Errorf("wrapped: %w", frankenphp.ErrMaxWaitTimeExceeded), codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w = failingWorkers{tc.err}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			_, err := HandleRequest(cancelOnErrContext{ctx, cancel}, nil)
			if status.Code(err) != tc.code {
				t.Fatalf("got %v, want %v", err, tc.code)
			}
		})
	}
}

func TestAbandonedWorkerGoroutineExits(t *testing.T) {
	original, duration := w, maxCallDuration
	t.Cleanup(func() { w, maxCallDuration = original, duration })
	worker := blockingWorkers{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	w, maxCallDuration = worker, 100*time.Millisecond
	call := make(chan error, 1)
	go func() { _, err := HandleRequest(context.Background(), nil); call <- err }()
	<-worker.started
	if err := <-call; status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("got %v, want DeadlineExceeded", err)
	}
	stacks := func() string {
		var out bytes.Buffer
		_ = pprof.Lookup("goroutine").WriteTo(&out, 2)
		return out.String()
	}
	if !strings.Contains(stacks(), "HandleRequest.func1") {
		t.Fatal("worker goroutine not found before release")
	}
	close(worker.release)
	deadline := time.Now().Add(2 * time.Second)
	for strings.Contains(stacks(), "HandleRequest.func1") {
		if time.Now().After(deadline) {
			t.Fatal("worker goroutine remained blocked after release")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type testTransportStream struct{}

func (testTransportStream) Method() string               { return "/test.Service/Call" }
func (testTransportStream) SetHeader(metadata.MD) error  { return nil }
func (testTransportStream) SendHeader(metadata.MD) error { return nil }
func (testTransportStream) SetTrailer(metadata.MD) error { return nil }

func TestAbandonedCallWarning(t *testing.T) {
	original, duration, logger := w, maxCallDuration, callLogger
	t.Cleanup(func() { w, maxCallDuration, callLogger = original, duration, logger })
	for _, tc := range []struct {
		name     string
		duration time.Duration
		cancel   bool
		code     codes.Code
	}{{"deadline", 100 * time.Millisecond, false, codes.DeadlineExceeded}, {"cancel", 0, true, codes.Canceled}} {
		t.Run(tc.name, func(t *testing.T) {
			worker := blockingWorkers{make(chan struct{}), make(chan struct{}), make(chan struct{})}
			w, maxCallDuration = worker, tc.duration
			var logs bytes.Buffer
			callLogger = slog.New(slog.NewTextHandler(&logs, nil))
			base := grpc.NewContextWithServerTransportStream(context.Background(), testTransportStream{})
			ctx, cancel := context.WithCancel(base)
			defer cancel()
			call := make(chan error, 1)
			go func() { _, err := HandleRequest(ctx, "secret request body"); call <- err }()
			<-worker.started
			if tc.cancel {
				cancel()
			}
			err := <-call
			close(worker.release)
			<-worker.finished
			if status.Code(err) != tc.code || !strings.Contains(logs.String(), "WARN") || !strings.Contains(logs.String(), "/test.Service/Call") || strings.Contains(logs.String(), "secret request body") {
				t.Fatalf("error = %v, logs = %q", err, logs.String())
			}
		})
	}
}

func TestRawCodecInvalidType(t *testing.T) {
	codec := rawCodec{}
	for _, value := range []any{"bad", (*[]byte)(nil)} {
		if _, err := codec.Marshal(value); err == nil {
			t.Fatalf("Marshal(%T) succeeded", value)
		}
		if err := codec.Unmarshal(nil, value); err == nil {
			t.Fatalf("Unmarshal(%T) succeeded", value)
		}
	}
}

type failingWorkers struct{ err error }

func (f failingWorkers) SendRequest(http.ResponseWriter, *http.Request) error { return f.err }
func (f failingWorkers) SendMessage(context.Context, any, http.ResponseWriter) (any, error) {
	return nil, f.err
}
func (f failingWorkers) NumThreads() int { return 0 }

type requestStream struct {
	grpc.ServerStream
	received int
	extra    bool
	empty    bool
}

func (s *requestStream) Context() context.Context { return context.Background() }
func (s *requestStream) RecvMsg(any) error {
	if s.empty {
		return io.EOF
	}
	if s.received > 0 && !s.extra || s.received > 1 {
		return io.EOF
	}
	s.received++
	return nil
}
func (s *requestStream) SendMsg(any) error { return nil }

type responseWorkers struct{ response any }

func (f responseWorkers) SendRequest(http.ResponseWriter, *http.Request) error { return nil }
func (f responseWorkers) SendMessage(context.Context, any, http.ResponseWriter) (any, error) {
	return f.response, nil
}
func (f responseWorkers) NumThreads() int { return 1 }

func TestRawRejectsStreaming(t *testing.T) {
	g := &Grpc{}
	if err := g.handleRaw(nil, &requestStream{extra: true}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("got %v, want Unimplemented", err)
	}
}

func TestRawRejectsEmptyRequest(t *testing.T) {
	g := &Grpc{}
	if err := g.handleRaw(nil, &requestStream{empty: true}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got %v, want InvalidArgument", err)
	}
}

func TestRawWorkerDeadline(t *testing.T) {
	original, duration := w, maxCallDuration
	t.Cleanup(func() { w, maxCallDuration = original, duration })
	worker := blockingWorkers{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	w, maxCallDuration = worker, 30*time.Millisecond
	g := &Grpc{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	err := g.handleRaw(nil, &requestStream{})
	close(worker.release)
	<-worker.finished
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("got %v, want DeadlineExceeded", err)
	}
}

func TestRawWorkerError(t *testing.T) {
	original := w
	t.Cleanup(func() { w = original })
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"shutdown", fmt.Errorf("wrapped: %w", frankenphp.ErrNotRunning), codes.Unavailable},
		{"max wait", fmt.Errorf("wrapped: %w", frankenphp.ErrMaxWaitTimeExceeded), codes.Unavailable},
		{"other", errors.New("worker broke"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w = failingWorkers{tc.err}
			var logs bytes.Buffer
			g := &Grpc{logger: slog.New(slog.NewTextHandler(&logs, nil))}
			err := g.handleRaw(nil, &requestStream{})
			if status.Code(err) != tc.code || !strings.Contains(logs.String(), tc.err.Error()) {
				t.Fatalf("code = %v, logs = %q", status.Code(err), logs.String())
			}
		})
	}
}

func TestRawNilWorkerResponse(t *testing.T) {
	original := w
	t.Cleanup(func() { w = original })
	w = failingWorkers{}
	g := &Grpc{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := g.handleRaw(nil, &requestStream{}); status.Code(err) != codes.Internal {
		t.Fatalf("got %v, want Internal", err)
	}
}

func TestRawResponseEnvelope(t *testing.T) {
	original := w
	t.Cleanup(func() { w = original })
	statusBytes := func(code int32, message string) string {
		data, err := proto.Marshal(&statuspb.Status{Code: code, Message: message})
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	envelope := func(fields map[string]any) any {
		return frankenphp.AssociativeArray[any]{Map: fields}
	}
	errorEnvelope := func(fields map[string]any) any {
		return envelope(map[string]any{"error": frankenphp.AssociativeArray[any]{Map: fields}})
	}
	for _, tc := range []struct {
		name     string
		response any
		code     codes.Code
	}{
		{"body", envelope(map[string]any{"body": "ok"}), codes.OK},
		{"body type", envelope(map[string]any{"body": true}), codes.Internal},
		{"error type", envelope(map[string]any{"error": "bad"}), codes.Internal},
		{"error code range", errorEnvelope(map[string]any{"code": int64(17), "message": "bad"}), codes.Internal},
		{"error without status", errorEnvelope(map[string]any{"code": int64(16), "message": "missing"}), codes.Unauthenticated},
		{"status invalid bytes", errorEnvelope(map[string]any{"code": int64(3), "message": "bad", "status_bin": "not-a-status"}), codes.Internal},
		{"status code mismatch", errorEnvelope(map[string]any{"code": int64(3), "message": "bad", "status_bin": statusBytes(5, "bad")}), codes.Internal},
		{"status message mismatch", errorEnvelope(map[string]any{"code": int64(3), "message": "bad", "status_bin": statusBytes(3, "other")}), codes.Internal},
		{"status valid", errorEnvelope(map[string]any{"code": int64(3), "message": "bad", "status_bin": statusBytes(3, "bad")}), codes.InvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w = responseWorkers{tc.response}
			g := &Grpc{logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
			err := g.handleRaw(nil, &requestStream{})
			if got := status.Code(err); got != tc.code {
				t.Fatalf("got %v, want %v", err, tc.code)
			}
		})
	}
}
