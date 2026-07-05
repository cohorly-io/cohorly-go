package cohorly

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// scriptedServer replies with scripted statuses per request (then 200),
// recording each batch it receives.
type scriptedServer struct {
	mu       sync.Mutex
	script   []int
	headers  map[int]http.Header // per scripted index
	batches  [][]map[string]any
	requests int
}

func (s *scriptedServer) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var batch []map[string]any
		_ = json.NewDecoder(r.Body).Decode(&batch)
		s.mu.Lock()
		idx := s.requests
		s.requests++
		s.batches = append(s.batches, batch)
		status := http.StatusOK
		if idx < len(s.script) {
			status = s.script[idx]
			if h, ok := s.headers[idx]; ok {
				for k, vs := range h {
					for _, v := range vs {
						w.Header().Add(k, v)
					}
				}
			}
		}
		s.mu.Unlock()
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = w.Write([]byte(`{"status":1,"inserted":1}`))
		} else {
			_, _ = w.Write([]byte(`{"status":0,"error":"scripted"}`))
		}
	}
}

func (s *scriptedServer) batchSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	sizes := make([]int, len(s.batches))
	for i, b := range s.batches {
		sizes[i] = len(b)
	}
	return sizes
}

func newTestBuffered(t *testing.T, script []int, headers map[int]http.Header, opts ...BufferedOption) (*BufferedClient, *scriptedServer) {
	t.Helper()
	srv := &scriptedServer{script: script, headers: headers}
	ts := httptest.NewServer(srv.handler())
	t.Cleanup(ts.Close)
	c := NewClient("tok", WithAPIHost(ts.URL))
	b := newBuffered(c, opts...) // no background loop: deterministic flushOnce calls
	return b, srv
}

func enqueueN(b *BufferedClient, n int) {
	for i := 0; i < n; i++ {
		b.Enqueue(b.NewEvent("e", "u", map[string]any{"i": i}))
	}
}

func TestBuffered400DropsBatch(t *testing.T) {
	b, srv := newTestBuffered(t, []int{400}, nil, WithFlushBatchSize(10))
	enqueueN(b, 3)

	delay, err := b.flushOnce(context.Background())
	if err != nil || delay != 0 {
		t.Fatalf("400 should drop silently: delay=%v err=%v", delay, err)
	}
	if b.Len() != 0 {
		t.Errorf("queue len = %d want 0 (batch dropped)", b.Len())
	}
	// No retry of the dropped payload.
	if _, err := b.flushOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if srv.requests != 1 {
		t.Errorf("requests = %d want 1", srv.requests)
	}
}

func TestBuffered413HalvesBatchSize(t *testing.T) {
	// 413 twice: batch size 8 -> 4 -> 2, then delivery succeeds in 2-event
	// batches.
	b, srv := newTestBuffered(t, []int{413, 413}, nil, WithFlushBatchSize(8))
	enqueueN(b, 8)

	for i := 0; i < 10 && b.Len() > 0; i++ {
		delay, err := b.flushOnce(context.Background())
		if err != nil {
			t.Fatalf("flushOnce: %v", err)
		}
		if delay != 0 {
			t.Fatalf("413 path must not back off, delay=%v", delay)
		}
	}
	if b.Len() != 0 {
		t.Fatalf("queue not drained, len=%d", b.Len())
	}
	want := []int{8, 4, 2, 2, 2, 2}
	got := srv.batchSizes()
	if len(got) != len(want) {
		t.Fatalf("batch sizes = %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("batch %d size = %d want %d", i, got[i], want[i])
		}
	}
}

func TestBuffered413SingleEventDropped(t *testing.T) {
	// An event that 413s alone can never be delivered: dropped at floor 1.
	b, _ := newTestBuffered(t, []int{413, 413}, nil, WithFlushBatchSize(2))
	enqueueN(b, 1)

	if _, err := b.flushOnce(context.Background()); err != nil { // 2 -> 1
		t.Fatal(err)
	}
	if _, err := b.flushOnce(context.Background()); err != nil { // floor 1: drop event
		t.Fatal(err)
	}
	if b.Len() != 0 {
		t.Errorf("oversized event not dropped, len=%d", b.Len())
	}
	b.mu.Lock()
	if b.batchSize != 1 {
		t.Errorf("batchSize = %d want 1", b.batchSize)
	}
	b.mu.Unlock()
}

func TestBuffered429HonorsRetryAfterAndRetriesSamePayload(t *testing.T) {
	b, srv := newTestBuffered(t,
		[]int{429},
		map[int]http.Header{0: {"Retry-After": []string{"3"}}},
		WithFlushBatchSize(10))
	enqueueN(b, 2)

	delay, err := b.flushOnce(context.Background())
	if err == nil {
		t.Fatal("expected error on 429")
	}
	if delay != 3*time.Second {
		t.Errorf("delay = %v want 3s (Retry-After honored, no jitter)", delay)
	}
	if b.Len() != 2 {
		t.Errorf("queue len = %d want 2 (kept for retry)", b.Len())
	}

	// Retry succeeds with the identical payload.
	if _, err := b.flushOnce(context.Background()); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if b.Len() != 0 {
		t.Errorf("queue len = %d want 0", b.Len())
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	first, _ := json.Marshal(srv.batches[0])
	second, _ := json.Marshal(srv.batches[1])
	if string(first) != string(second) {
		t.Errorf("retried payload differs:\n%s\n%s", first, second)
	}
}

func TestBufferedRetryAfterCapped(t *testing.T) {
	b, _ := newTestBuffered(t,
		[]int{429},
		map[int]http.Header{0: {"Retry-After": []string{"3600"}}}, // 1h > 10min cap
		WithFlushBatchSize(10))
	enqueueN(b, 1)

	delay, err := b.flushOnce(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
	if delay != defaultRetryCap {
		t.Errorf("delay = %v want cap %v", delay, defaultRetryCap)
	}
}

func TestBuffered401KeepsQueueMaxBackoff(t *testing.T) {
	b, _ := newTestBuffered(t, []int{401}, nil, WithFlushBatchSize(10))
	enqueueN(b, 4)

	delay, err := b.flushOnce(context.Background())
	if err == nil {
		t.Fatal("expected error on 401")
	}
	if b.Len() != 4 {
		t.Errorf("queue len = %d want 4 (kept)", b.Len())
	}
	// Max backoff with +/-20% jitter.
	lo := time.Duration(float64(defaultRetryCap) * 0.8)
	hi := time.Duration(float64(defaultRetryCap) * 1.2)
	if delay < lo || delay > hi {
		t.Errorf("delay = %v want within [%v, %v]", delay, lo, hi)
	}
}

func TestBufferedNetworkErrorBackoffProgression(t *testing.T) {
	// Point at a closed server to force network errors.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	ts.Close()
	c := NewClient("tok", WithAPIHost(ts.URL))
	b := newBuffered(c, WithFlushBatchSize(10))
	enqueueN(b, 1)

	// base 2s, doubling, +/-20% jitter
	want := []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second}
	for i, base := range want {
		delay, err := b.flushOnce(context.Background())
		if err == nil {
			t.Fatalf("attempt %d: expected network error", i)
		}
		lo := time.Duration(float64(base) * 0.8)
		hi := time.Duration(float64(base) * 1.2)
		if delay < lo || delay > hi {
			t.Errorf("attempt %d: delay = %v want within [%v, %v]", i, delay, lo, hi)
		}
	}
	if b.Len() != 1 {
		t.Errorf("queue len = %d want 1 (kept across retries)", b.Len())
	}
}

func TestBufferedBackoffCapAndReset(t *testing.T) {
	b, _ := newTestBuffered(t, []int{500}, nil, WithFlushBatchSize(10))
	b.retryBase = time.Second
	b.backoff = defaultRetryCap // already at cap
	enqueueN(b, 1)

	delay, err := b.flushOnce(context.Background())
	if err == nil {
		t.Fatal("expected error on 500")
	}
	if delay > time.Duration(float64(defaultRetryCap)*1.2) {
		t.Errorf("delay = %v exceeds cap+jitter", delay)
	}
	// Success resets the backoff.
	if _, err := b.flushOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	if b.backoff != 0 {
		t.Errorf("backoff = %v want 0 after success", b.backoff)
	}
	b.mu.Unlock()
}

func TestBufferedQueueCapDropsOldest(t *testing.T) {
	b, srv := newTestBuffered(t, nil, nil, WithQueueCapacity(5), WithFlushBatchSize(10))
	enqueueN(b, 8) // 0..7; capacity 5 -> oldest 3 dropped, keep 3..7

	if b.Len() != 5 {
		t.Fatalf("queue len = %d want 5", b.Len())
	}
	if err := b.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	batch := srv.batches[0]
	if len(batch) != 5 {
		t.Fatalf("batch len = %d", len(batch))
	}
	for i, ev := range batch {
		got := ev["properties"].(map[string]any)["i"].(float64)
		if int(got) != i+3 {
			t.Errorf("event %d: i = %v want %d (oldest dropped first)", i, got, i+3)
		}
	}
}

func TestBufferedBackgroundDeliveryAndClose(t *testing.T) {
	srv := &scriptedServer{}
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()
	c := NewClient("tok", WithAPIHost(ts.URL))
	b := NewBufferedClient(c, WithFlushInterval(10*time.Millisecond), WithFlushBatchSize(2))

	enqueueN(b, 5)
	deadline := time.Now().Add(2 * time.Second)
	for b.Len() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if b.Len() != 0 {
		t.Fatalf("background loop did not drain queue, len=%d", b.Len())
	}

	// Close flushes what remains.
	enqueueN(b, 1)
	if err := b.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	total := 0
	for _, n := range srv.batchSizes() {
		total += n
	}
	if total != 6 {
		t.Errorf("delivered %d events want 6", total)
	}
}

func TestBufferedFlushStopsOnRetryableError(t *testing.T) {
	b, _ := newTestBuffered(t, []int{503}, nil, WithFlushBatchSize(10))
	enqueueN(b, 2)

	err := b.Flush(context.Background())
	if err == nil {
		t.Fatal("expected error from Flush on 503")
	}
	if b.Len() != 2 {
		t.Errorf("queue len = %d want 2 (kept)", b.Len())
	}
}
