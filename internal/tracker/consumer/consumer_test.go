package consumer_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"trackflow/internal/domain"
	"trackflow/internal/eventstream"
	"trackflow/internal/tracker/consumer"
	"trackflow/internal/tracker/storage"
)

// fakeMsg implements the parts of jetstream.Msg the consumer touches;
// the embedded interface panics loudly if anything else gets called.
type fakeMsg struct {
	jetstream.Msg
	mu     sync.Mutex
	data   []byte
	acked  bool
	naked  bool
	termed bool
}

func (m *fakeMsg) Data() []byte { return m.data }

func (m *fakeMsg) Ack() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.acked = true
	return nil
}

func (m *fakeMsg) NakWithDelay(time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.naked = true
	return nil
}

func (m *fakeMsg) TermWithReason(string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.termed = true
	return nil
}

type fakeBatch struct {
	msgs chan jetstream.Msg
	err  error
}

func newFakeBatch(msgs ...jetstream.Msg) *fakeBatch {
	ch := make(chan jetstream.Msg, len(msgs))
	for _, m := range msgs {
		ch <- m
	}
	close(ch)
	return &fakeBatch{msgs: ch}
}

func (b *fakeBatch) Messages() <-chan jetstream.Msg { return b.msgs }
func (b *fakeBatch) Error() error                   { return b.err }

type fakeFetcher struct {
	batches []jetstream.MessageBatch
	calls   int
}

func (f *fakeFetcher) Fetch(int, ...jetstream.FetchOpt) (jetstream.MessageBatch, error) {
	if f.calls >= len(f.batches) {
		return newFakeBatch(), nil // empty batch: fetch timed out quietly
	}
	b := f.batches[f.calls]
	f.calls++
	return b, nil
}

type applierCall struct {
	events []domain.TrackingEvent
}

type fakeApplier struct {
	calls []applierCall
	stats storage.ApplyStats
	err   error
}

func (a *fakeApplier) ApplyEvents(_ context.Context, events []domain.TrackingEvent) (storage.ApplyStats, error) {
	a.calls = append(a.calls, applierCall{events: events})
	if a.err != nil {
		return storage.ApplyStats{}, a.err
	}
	return a.stats, nil
}

type fakeInvalidator struct {
	invalidated [][]string
}

func (i *fakeInvalidator) Invalidate(_ context.Context, trackingNumbers []string) {
	i.invalidated = append(i.invalidated, trackingNumbers)
}

func encodedMsg(t *testing.T, tn string) *fakeMsg {
	t.Helper()
	e := domain.TrackingEvent{
		EventID:        uuid.New(),
		TrackingNumber: tn,
		Type:           domain.EventPickedUp,
		OccurredAt:     time.Date(2026, 7, 12, 10, 0, 0, 0, time.UTC),
	}
	data, err := eventstream.Encode(e)
	require.NoError(t, err)
	return &fakeMsg{data: data}
}

func newConsumer(f consumer.Fetcher, a consumer.Applier, i consumer.Invalidator) *consumer.Consumer {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return consumer.New(f, a, i, log, consumer.Options{BatchSize: 16, BatchWait: 10 * time.Millisecond})
}

func TestProcessOnce_AppliesAcksAndInvalidates(t *testing.T) {
	m1, m2 := encodedMsg(t, "CF12345ABCDE"), encodedMsg(t, "CF12345ABCDF")
	applier := &fakeApplier{stats: storage.ApplyStats{
		Applied:                2,
		ChangedTrackingNumbers: []string{"CF12345ABCDE", "CF12345ABCDF"},
	}}
	invalidator := &fakeInvalidator{}
	c := newConsumer(&fakeFetcher{batches: []jetstream.MessageBatch{newFakeBatch(m1, m2)}}, applier, invalidator)

	require.NoError(t, c.ProcessOnce(context.Background()))

	require.Len(t, applier.calls, 1)
	assert.Len(t, applier.calls[0].events, 2)
	assert.True(t, m1.acked)
	assert.True(t, m2.acked)
	require.Len(t, invalidator.invalidated, 1)
	assert.Equal(t, []string{"CF12345ABCDE", "CF12345ABCDF"}, invalidator.invalidated[0])
}

func TestProcessOnce_PoisonMessageTerminatedOthersProcessed(t *testing.T) {
	poison := &fakeMsg{data: []byte("not a protobuf at all -- poison")}
	good := encodedMsg(t, "CF12345ABCDE")
	applier := &fakeApplier{stats: storage.ApplyStats{Applied: 1}}
	c := newConsumer(&fakeFetcher{batches: []jetstream.MessageBatch{newFakeBatch(poison, good)}}, applier, &fakeInvalidator{})

	require.NoError(t, c.ProcessOnce(context.Background()))

	assert.True(t, poison.termed, "undecodable message must be terminated, not redelivered forever")
	assert.False(t, poison.acked)
	assert.True(t, good.acked)
	require.Len(t, applier.calls, 1)
	assert.Len(t, applier.calls[0].events, 1)
}

func TestProcessOnce_ApplyFailureNaksForRedelivery(t *testing.T) {
	m1, m2 := encodedMsg(t, "CF12345ABCDE"), encodedMsg(t, "CF12345ABCDF")
	applier := &fakeApplier{err: errors.New("db is down")}
	invalidator := &fakeInvalidator{}
	c := newConsumer(&fakeFetcher{batches: []jetstream.MessageBatch{newFakeBatch(m1, m2)}}, applier, invalidator)

	require.NoError(t, c.ProcessOnce(context.Background()))

	assert.True(t, m1.naked)
	assert.True(t, m2.naked)
	assert.False(t, m1.acked)
	assert.Empty(t, invalidator.invalidated)
}

func TestProcessOnce_EmptyBatchIsQuiet(t *testing.T) {
	applier := &fakeApplier{}
	c := newConsumer(&fakeFetcher{}, applier, &fakeInvalidator{})

	require.NoError(t, c.ProcessOnce(context.Background()))
	assert.Empty(t, applier.calls)
}
