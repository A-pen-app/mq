package pubsub

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub"
	"cloud.google.com/go/pubsub/pstest"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// fakeSubscription is one topic with one subscription on the in-process pstest
// server. While denied is set, pulling fails the way it does for a service
// account with subscriptions.get and without subscriptions.consume: the
// existence check passes, the pull is refused, and an open stream is cut.
type fakeSubscription struct {
	topic  *pubsub.Topic
	denied atomic.Bool
	down   atomic.Bool  // Pub/Sub cannot be reached; the client retries this itself
	pulls  atomic.Int64 // streams the client tried to open
}

var errDenied = status.Error(codes.PermissionDenied, "missing pubsub.subscriptions.consume")

type deniableStream struct {
	grpc.ClientStream
	f *fakeSubscription
}

func (s *deniableStream) RecvMsg(m any) error {
	got := make(chan error, 1)
	go func() { got <- s.ClientStream.RecvMsg(m) }()
	for {
		select {
		case err := <-got:
			return err
		case <-time.After(5 * time.Millisecond):
			if s.f.denied.Load() {
				return errDenied
			}
		}
	}
}

func newFakeSubscription(t *testing.T) *fakeSubscription {
	t.Helper()
	ctx := context.Background()
	f := &fakeSubscription{}
	srv := pstest.NewServer()
	t.Cleanup(func() { srv.Close() })
	conn, err := grpc.NewClient(srv.Addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			f.pulls.Add(1)
			if f.denied.Load() {
				return nil, errDenied
			}
			if f.down.Load() {
				return nil, status.Error(codes.Unavailable, "no connection")
			}
			cs, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil {
				return nil, err
			}
			return &deniableStream{ClientStream: cs, f: f}, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	cl, err := pubsub.NewClient(ctx, "test-project", option.WithGRPCConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cl.Close() })
	if f.topic, err = cl.CreateTopic(ctx, "svc-action"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.topic.Stop)
	if _, err := cl.CreateSubscription(ctx, "svc-action.test", pubsub.SubscriptionConfig{Topic: f.topic}); err != nil {
		t.Fatal(err)
	}
	oldClient, oldConfig := client, c
	client, c = cl, &Config{ProjectID: "test-project", Topics: map[string]TopicConfig{"svc-action": {SubscriptionID: "svc-action.test"}}}
	receiving, stopReceiving = context.WithCancel(ctx)
	t.Cleanup(func() {
		// Receive has no context of its own; what Finalize does ends it.
		stopReceiving()
		eventually(t, "every receive loop to end", func() bool { return runningReceivers() == 0 })
		client, c = oldClient, oldConfig
	})
	return f
}

func (f *fakeSubscription) publish(t *testing.T, body string) {
	t.Helper()
	if _, err := f.topic.Publish(context.Background(), &pubsub.Message{Data: []byte(body)}).Get(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func runningReceivers() int {
	receiversMu.Lock()
	defer receiversMu.Unlock()
	return len(receivers)
}

// wantMessage reads until body comes. A message whose ack was lost with its
// stream is delivered again, so others may come first.
func wantMessage(t *testing.T, ch <-chan []byte, body string) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case got := <-ch:
			if string(got) == body {
				return
			}
		case <-deadline:
			t.Fatalf("message %q did not come", body)
		}
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("not reached: %s", what)
}

// receiveVariants are the auto-ack receives; both run the same loop.
var receiveVariants = map[string]func(context.Context) (<-chan []byte, error){
	"Receive": func(context.Context) (<-chan []byte, error) { return (&Store{}).Receive("svc-action") },
	"ReceiveWithContext": func(ctx context.Context) (<-chan []byte, error) {
		return (&Store{}).ReceiveWithContext(ctx, "svc-action")
	},
}

func TestReceiveComesBackAfterStartingWithoutPermission(t *testing.T) {
	for name, receive := range receiveVariants {
		t.Run(name, func(t *testing.T) {
			setRetry(t, 10*time.Millisecond, 20*time.Millisecond)
			f := newFakeSubscription(t)
			f.denied.Store(true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ch, err := receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			eventually(t, "a refused pull", func() bool { return f.pulls.Load() > 0 })
			f.publish(t, "sent while refused")
			f.denied.Store(false)
			wantMessage(t, ch, "sent while refused")
		})
	}
}

func TestReceiveComesBackAfterLosingPermission(t *testing.T) {
	for name, receive := range receiveVariants {
		t.Run(name, func(t *testing.T) {
			setRetry(t, 10*time.Millisecond, 20*time.Millisecond)
			f := newFakeSubscription(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ch, err := receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			f.publish(t, "before")
			wantMessage(t, ch, "before")

			// Twice: an error channel with room for one only survives the first.
			for _, body := range []string{"first outage", "second outage"} {
				f.denied.Store(true)
				pulls := f.pulls.Load()
				eventually(t, "a refused pull", func() bool { return f.pulls.Load() > pulls })
				f.publish(t, body)
				f.denied.Store(false)
				wantMessage(t, ch, body)
			}
		})
	}
}

func TestReceiveErrorNamesTheFailingSubscription(t *testing.T) {
	logs := captureLogs(t)
	setRetry(t, 10*time.Millisecond, 20*time.Millisecond)
	f := newFakeSubscription(t)
	if err := ReceiveError(0); err != nil {
		t.Fatalf("no receiver runs yet, got %v", err)
	}
	f.denied.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := (&Store{}).ReceiveWithContext(ctx, "svc-action")
	if err != nil {
		t.Fatal(err)
	}

	eventually(t, "ReceiveError after several failures", func() bool {
		err := ReceiveError(0)
		return err != nil && !strings.Contains(err.Error(), "1 times")
	})
	err = ReceiveError(0)
	if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), "projects/test-project/subscriptions/svc-action.test") {
		t.Fatalf("ReceiveError = %v, want the subscription and PermissionDenied", err)
	}
	if err := ReceiveError(time.Hour); err != nil {
		t.Fatalf("failing for less than the grace period, got %v", err)
	}

	f.denied.Store(false)
	f.publish(t, "back")
	wantMessage(t, ch, "back")
	eventually(t, "no error once a message came", func() bool { return ReceiveError(0) == nil })

	host, _ := os.Hostname()
	for _, want := range []string{"pubsub receive failed", "subscription=projects/test-project/subscriptions/svc-action.test", "pod=" + host, "PermissionDenied", "pubsub receive recovered"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("log has no %q:\n%s", want, logs)
		}
	}
}

// A quiet subscription must stop being reported without a message.
func TestReceiveErrorClearsOnAnIdleSubscription(t *testing.T) {
	setRetry(t, 10*time.Millisecond, 20*time.Millisecond)
	set(t, &receiveSettled, 50*time.Millisecond)
	f := newFakeSubscription(t)
	f.denied.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if _, err := (&Store{}).ReceiveWithContext(ctx, "svc-action"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a failure", func() bool { return ReceiveError(0) != nil })
	f.denied.Store(false)
	eventually(t, "no error without a message", func() bool { return ReceiveError(0) == nil })
}

// The client retries an unreachable Pub/Sub inside Receive and returns nothing,
// so a receive that has not failed for a while is no proof that it works.
func TestUnreachablePubSubIsNotLoggedAsRecovered(t *testing.T) {
	setRetry(t, time.Millisecond, 5*time.Millisecond)
	set(t, &receiveSettled, 50*time.Millisecond)
	logs := captureLogs(t)
	f := newFakeSubscription(t)
	f.denied.Store(true)
	ch, err := (&Store{}).Receive("svc-action")
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the refused receive to be reported", func() bool { return ReceiveError(0) != nil })

	f.down.Store(true)
	f.denied.Store(false)
	eventually(t, "the failures to be cleared", func() bool { return ReceiveError(0) == nil })
	eventually(t, "the log line", func() bool { return strings.Contains(logs.String(), "no longer refused") })
	if strings.Contains(logs.String(), "recovered") {
		t.Errorf("logged a recovery while nothing can be received:\n%s", logs.String())
	}

	f.down.Store(false)
	f.publish(t, "after the outage")
	wantMessage(t, ch, "after the outage")
}

func TestReceiveTimeoutIsNotAFailure(t *testing.T) {
	logs := captureLogs(t)
	set(t, &receiveTimeout, 30*time.Millisecond)
	f := newFakeSubscription(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch, err := (&Store{}).ReceiveWithContext(ctx, "svc-action")
	if err != nil {
		t.Fatal(err)
	}
	opened := f.pulls.Load()
	eventually(t, "receiving again after the timeout", func() bool { return f.pulls.Load() > opened+20 })
	f.publish(t, "after")
	wantMessage(t, ch, "after")
	if err := ReceiveError(0); err != nil || logs.String() != "" {
		t.Fatalf("a timeout was taken for a failure: %v\n%s", err, logs)
	}
}

func TestReceiveWithContextStopsWithItsContext(t *testing.T) {
	setRetry(t, 10*time.Millisecond, 20*time.Millisecond)
	f := newFakeSubscription(t)
	f.denied.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	if _, err := (&Store{}).ReceiveWithContext(ctx, "svc-action"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a failure", func() bool { return ReceiveError(0) != nil })
	cancel()
	eventually(t, "the receiver to be gone", func() bool { return runningReceivers() == 0 })
	if err := ReceiveError(0); err != nil {
		t.Fatalf("a receiver that was stopped is still reported: %v", err)
	}
}

// After Finalize the client is closed; the loop must end, not log the closed
// connection once a minute until the process is gone.
func TestFinalizeEndsReceive(t *testing.T) {
	logs := captureLogs(t)
	newFakeSubscription(t)
	if _, err := (&Store{}).Receive("svc-action"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the receiver to run", func() bool { return runningReceivers() == 1 })
	oldPublisher := publisher
	publisher = nil
	Finalize()
	publisher = oldPublisher
	eventually(t, "the receiver to be gone", func() bool { return runningReceivers() == 0 })
	if logs.String() != "" {
		t.Fatalf("closing down was logged as a failure:\n%s", logs)
	}
}

func TestRefusedReceiveIsRetriedSlowly(t *testing.T) {
	setRetry(t, 100*time.Millisecond, 400*time.Millisecond)
	f := newFakeSubscription(t)
	f.denied.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := (&Store{}).ReceiveWithContext(ctx, "svc-action"); err != nil {
		t.Fatal(err)
	}
	<-ctx.Done()
	// Waits are at least 50, 100, 200, 200, 200ms: at most 6 rounds, each
	// opening one stream per goroutine of the client.
	if limit := int64(6 * pubsub.DefaultReceiveSettings.NumGoroutines); f.pulls.Load() > limit {
		t.Fatalf("%d pulls in a second, want at most %d", f.pulls.Load(), limit)
	}
}

func TestRetryWait(t *testing.T) {
	for failures, full := range map[int]time.Duration{1: 2 * time.Second, 2: 4 * time.Second, 5: 32 * time.Second, 6: time.Minute, 40: time.Minute, 1 << 40: time.Minute} {
		for range 200 {
			if got := retryWait(failures); got < full/2 || got > full {
				t.Fatalf("retryWait(%d) = %s, want between %s and %s", failures, got, full/2, full)
			}
		}
	}
}

func setRetry(t *testing.T, min, max time.Duration) {
	t.Helper()
	set(t, &receiveRetryMin, min)
	set(t, &receiveRetryMax, max)
}

func set(t *testing.T, v *time.Duration, d time.Duration) {
	t.Helper()
	old := *v
	*v = d
	t.Cleanup(func() { *v = old })
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	out, old := &syncBuffer{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(out, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return out
}
