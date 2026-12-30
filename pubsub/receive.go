package pubsub

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sort"
	"sync"
	"time"

	"cloud.google.com/go/pubsub"
)

var (
	// A receive that fails is started again after receiveRetryMin, doubling up
	// to receiveRetryMax. Without the wait, a subscription the service account
	// may not consume is retried tens of thousands of times a second.
	receiveRetryMin = 2 * time.Second
	receiveRetryMax = time.Minute
	// receiveSettled is how long a receive has to run without a message before
	// earlier failures are forgotten. A refused one ends well before this.
	receiveSettled = 30 * time.Second
)

// receiverState is what is known about one running receive loop.
type receiverState struct {
	subscription string
	mu           sync.Mutex
	failures     int       // failed receives in a row
	failingSince time.Time // when the first of them failed
	lastErr      error
}

func (r *receiverState) failed(err error) (failures int, since time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.failures == 0 {
		r.failingSince = time.Now()
	}
	r.failures++
	r.lastErr = err
	return r.failures, r.failingSince
}

// received clears the failures because a message came in.
func (r *receiverState) received() { r.clear("mq: pubsub receive recovered") }

// settled clears the failures because Receive has not failed again. That is as
// far as an idle subscription can be told apart from a refused one, but it is
// no proof of recovery: the client retries an unreachable Pub/Sub inside
// Receive without returning.
func (r *receiverState) settled() {
	r.clear("mq: pubsub receive no longer refused, no message received yet")
}

// clear forgets the failures and logs msg, once per outage.
func (r *receiverState) clear(msg string) {
	r.mu.Lock()
	failures, since := r.failures, r.failingSince
	r.failures, r.failingSince, r.lastErr = 0, time.Time{}, nil
	r.mu.Unlock()
	if failures > 0 {
		slog.Info(msg, "subscription", r.subscription, "pod", podName(),
			"failures", failures, "failing_for", time.Since(since).Round(time.Second).String())
	}
}

var (
	receiversMu sync.Mutex
	receivers   = make(map[*receiverState]struct{})

	// receiving is done once Finalize is called, which ends every receive loop:
	// a loop that outlived its client would retry a closed connection forever.
	receiving, stopReceiving = context.WithCancel(context.Background())
)

// ReceiveError reports the subscriptions of this process whose receive has kept
// failing for at least grace, or nil. Receive and ReceiveWithContext retry on
// their own, so a service that does not check this still recovers; it is for a
// readiness check or an alert to see a pod that Pub/Sub refuses.
//
// It only knows the errors Receive returns, such as PermissionDenied. The client
// retries Unavailable, Internal, DeadlineExceeded and Aborted by itself, so nil
// does not mean messages arrive. To alert on a subscription nobody consumes,
// whatever the reason, use its oldest_unacked_message_age metric.
func ReceiveError(grace time.Duration) error {
	receiversMu.Lock()
	states := make([]*receiverState, 0, len(receivers))
	for r := range receivers {
		states = append(states, r)
	}
	receiversMu.Unlock()
	sort.Slice(states, func(i, j int) bool { return states[i].subscription < states[j].subscription })

	var errs []error
	for _, r := range states {
		r.mu.Lock()
		if r.failures > 0 && time.Since(r.failingSince) >= grace {
			errs = append(errs, fmt.Errorf("subscription %s: receive failing since %s, %d times in a row: %w",
				r.subscription, r.failingSince.UTC().Format(time.RFC3339), r.failures, r.lastErr))
		}
		r.mu.Unlock()
	}
	return errors.Join(errs...)
}

// receiveLoop receives from sub until ctx is done or Finalize is called. It
// never gives up on an error: it logs it, waits, and receives again.
func receiveLoop(ctx context.Context, sub *pubsub.Subscription, handle func(context.Context, *pubsub.Message)) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(receiving, cancel)()

	state := &receiverState{subscription: sub.String()}
	receiversMu.Lock()
	receivers[state] = struct{}{}
	receiversMu.Unlock()
	defer func() {
		receiversMu.Lock()
		delete(receivers, state)
		receiversMu.Unlock()
	}()

	for ctx.Err() == nil {
		err := receiveOnce(ctx, sub, state, handle)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			// receiveTimeout ended it, which is not a failure.
			continue
		}
		failures, since := state.failed(err)
		wait := retryWait(failures)
		slog.Error("mq: pubsub receive failed, retrying", "subscription", state.subscription, "pod", podName(),
			"error", err, "failures", failures, "failing_since", since.UTC().Format(time.RFC3339), "retry_in", wait.String())
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
}

// receiveOnce runs one Receive, which blocks until it fails or receiveTimeout
// has passed.
func receiveOnce(ctx context.Context, sub *pubsub.Subscription, state *receiverState, handle func(context.Context, *pubsub.Message)) error {
	ctx, cancel := context.WithTimeout(ctx, receiveTimeout)
	defer cancel()

	settled := time.AfterFunc(receiveSettled, state.settled)
	defer settled.Stop()

	var first sync.Once
	return sub.Receive(ctx, func(ctx context.Context, msg *pubsub.Message) {
		first.Do(state.received)
		handle(ctx, msg)
	})
}

// retryWait is the wait after the given number of failures in a row: between
// half and all of the doubled delay, so that pods failing together do not come
// back together.
func retryWait(failures int) time.Duration {
	wait := receiveRetryMax
	if shift := failures - 1; shift < 16 && receiveRetryMin<<shift < receiveRetryMax {
		wait = receiveRetryMin << shift
	}
	return wait/2 + rand.N(wait/2+1)
}

func podName() string {
	name, _ := os.Hostname()
	return name
}
