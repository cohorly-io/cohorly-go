package cohorly

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"
)

// Buffered client defaults.
const (
	// DefaultFlushInterval is how often the background loop flushes the
	// queue when nothing else wakes it.
	DefaultFlushInterval = 10 * time.Second
	// DefaultFlushBatchSize is the number of events sent per flush request.
	DefaultFlushBatchSize = 50
	// DefaultQueueCapacity is the maximum number of queued events; when
	// full, the oldest events are dropped.
	DefaultQueueCapacity = 1000
)

// Retry contract defaults (shared across Cohorly SDKs).
const (
	defaultRetryBase = 2 * time.Second
	defaultRetryCap  = 10 * time.Minute
)

// BufferedClient wraps a Client with an in-memory queue and a background
// flush loop. Enqueue is non-blocking; events are delivered in batches and,
// on retryable failures, kept and retried with the shared Cohorly SDK retry
// contract:
//
//   - 429/5xx/network error: keep the queue and retry with exponential
//     backoff (base 2s, doubling, cap 10 min, +/-20% jitter), honoring
//     Retry-After (capped at 10 min).
//   - 413: halve the flush batch size (floor 1) and retry; a single event
//     that alone exceeds the server body cap is dropped.
//   - 400 (and other permanent 4xx): drop the batch.
//   - 401: keep the queue, back off at the maximum delay.
//   - Queue capped (default 1000 events); the oldest events are dropped
//     first.
//
// Server batch rejections are atomic, so retrying the same payload never
// duplicates events. A BufferedClient is safe for concurrent use.
type BufferedClient struct {
	*Client

	flushInterval time.Duration
	queueCap      int
	retryBase     time.Duration
	retryCap      time.Duration

	mu        sync.Mutex
	queue     []*Event
	batchSize int
	backoff   time.Duration // last computed backoff; 0 = healthy

	wake     chan struct{}
	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// BufferedOption configures a BufferedClient.
type BufferedOption func(*BufferedClient)

// WithFlushInterval sets how often the background loop flushes the queue.
// Defaults to DefaultFlushInterval.
func WithFlushInterval(d time.Duration) BufferedOption {
	return func(b *BufferedClient) {
		if d > 0 {
			b.flushInterval = d
		}
	}
}

// WithFlushBatchSize sets how many events are sent per flush request
// (clamped to MaxTrackBatch). Defaults to DefaultFlushBatchSize.
func WithFlushBatchSize(n int) BufferedOption {
	return func(b *BufferedClient) {
		if n > 0 {
			b.batchSize = min(n, MaxTrackBatch)
		}
	}
}

// WithQueueCapacity sets the maximum number of queued events; when the queue
// is full the oldest events are dropped. Defaults to DefaultQueueCapacity.
func WithQueueCapacity(n int) BufferedOption {
	return func(b *BufferedClient) {
		if n > 0 {
			b.queueCap = n
		}
	}
}

// NewBufferedClient creates a BufferedClient on top of client and starts its
// background flush loop. Call Close to flush remaining events and stop the
// loop.
func NewBufferedClient(client *Client, opts ...BufferedOption) *BufferedClient {
	b := newBuffered(client, opts...)
	b.wg.Add(1)
	go b.run()
	return b
}

// newBuffered builds a BufferedClient without starting the background loop
// (used directly by tests for deterministic flushing).
func newBuffered(client *Client, opts ...BufferedOption) *BufferedClient {
	b := &BufferedClient{
		Client:        client,
		flushInterval: DefaultFlushInterval,
		batchSize:     DefaultFlushBatchSize,
		queueCap:      DefaultQueueCapacity,
		retryBase:     defaultRetryBase,
		retryCap:      defaultRetryCap,
		wake:          make(chan struct{}, 1),
		stop:          make(chan struct{}),
	}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// Enqueue adds events to the queue without blocking. When the queue is at
// capacity the oldest events are dropped. A flush is triggered early once a
// full batch is queued.
func (b *BufferedClient) Enqueue(events ...*Event) {
	b.mu.Lock()
	for _, e := range events {
		if len(b.queue) >= b.queueCap {
			// Drop oldest in place to keep the backing array.
			copy(b.queue, b.queue[1:])
			b.queue = b.queue[:len(b.queue)-1]
		}
		b.queue = append(b.queue, e)
	}
	full := len(b.queue) >= b.batchSize
	b.mu.Unlock()
	if full {
		select {
		case b.wake <- struct{}{}:
		default:
		}
	}
}

// Len returns the number of events currently queued.
func (b *BufferedClient) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.queue)
}

// Flush synchronously drains the queue, sending batch after batch. It stops
// and returns the underlying error on the first retryable failure (the queue
// is kept for the background loop to retry); permanently rejected batches are
// dropped as per the retry contract.
func (b *BufferedClient) Flush(ctx context.Context) error {
	for b.Len() > 0 {
		if _, err := b.flushOnce(ctx); err != nil {
			return err
		}
	}
	return nil
}

// Close stops the background loop and attempts a final synchronous Flush of
// any remaining events. After Close the client must not be used.
func (b *BufferedClient) Close(ctx context.Context) error {
	b.stopOnce.Do(func() { close(b.stop) })
	b.wg.Wait()
	return b.Flush(ctx)
}

// run is the background flush loop.
func (b *BufferedClient) run() {
	defer b.wg.Done()
	timer := time.NewTimer(b.flushInterval)
	defer timer.Stop()
	for {
		select {
		case <-b.stop:
			return
		case <-b.wake:
		case <-timer.C:
		}
		delay, _ := b.flushOnce(context.Background())
		if delay <= 0 {
			if b.Len() > 0 {
				delay = time.Millisecond // more queued, flush again now
			} else {
				delay = b.flushInterval
			}
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(delay)
	}
}

// flushOnce sends at most one batch. It returns the delay to wait before the
// next attempt (0 = proceed immediately) and the transport error for
// retryable failures (nil when the batch was delivered, dropped, or the queue
// was empty).
func (b *BufferedClient) flushOnce(ctx context.Context) (time.Duration, error) {
	b.mu.Lock()
	n := min(b.batchSize, len(b.queue))
	if n == 0 {
		b.mu.Unlock()
		return 0, nil
	}
	batch := make([]*Event, n)
	copy(batch, b.queue[:n])
	b.mu.Unlock()

	err := b.post(ctx, "/track", batch)
	if err == nil {
		b.dequeue(n)
		b.resetBackoff()
		return 0, nil
	}

	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		switch {
		case httpErr.Status == http.StatusUnauthorized:
			// Invalid token: keep the queue, back off at the cap.
			return b.nextDelay(b.retryCap, 0), err
		case httpErr.Status == http.StatusRequestEntityTooLarge:
			// Payload too large: halve the batch size and retry now.
			b.mu.Lock()
			if b.batchSize > 1 {
				b.batchSize = max(1, b.batchSize/2)
				b.mu.Unlock()
				return 0, nil
			}
			b.mu.Unlock()
			// A single event exceeding the body cap can never be
			// delivered; drop it to avoid a livelock.
			b.dequeue(1)
			return 0, nil
		case httpErr.Status == http.StatusTooManyRequests || httpErr.Status >= 500:
			// Rate limited or server error: keep the queue, back off,
			// honoring Retry-After.
			return b.nextDelay(0, httpErr.RetryAfter), err
		default:
			// 400 and other permanent client errors: drop the batch.
			b.dequeue(n)
			b.resetBackoff()
			return 0, nil
		}
	}
	// Network error: keep the queue, back off.
	return b.nextDelay(0, 0), err
}

// dequeue removes the first n events from the queue.
func (b *BufferedClient) dequeue(n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n = min(n, len(b.queue))
	copy(b.queue, b.queue[n:])
	b.queue = b.queue[:len(b.queue)-n]
}

func (b *BufferedClient) resetBackoff() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.backoff = 0
}

// nextDelay advances the exponential backoff (base retryBase, doubling, cap
// retryCap) and returns the delay to wait. force pins the backoff to a fixed
// value (used for 401). A positive retryAfter is honored as-is, capped at
// retryCap, without jitter; otherwise +/-20% jitter is applied.
func (b *BufferedClient) nextDelay(force, retryAfter time.Duration) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.backoff == 0 {
		b.backoff = b.retryBase
	} else {
		b.backoff = min(b.backoff*2, b.retryCap)
	}
	if force > 0 {
		b.backoff = min(force, b.retryCap)
	}
	if retryAfter > 0 {
		return min(retryAfter, b.retryCap)
	}
	jitter := 1 + (rand.Float64()*0.4 - 0.2)
	return time.Duration(float64(b.backoff) * jitter)
}
