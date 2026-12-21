package circuitbreaker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestBreakerClosesAfterSuccessfulHalfOpenProbes(t *testing.T) {
	reader, cleanup := useTestMeter(t)
	defer cleanup()

	now := time.Unix(0, 0)
	breaker := newTestBreaker(t, Config{
		FailureThreshold: 2,
		OpenTimeout:      time.Minute,
		SuccessThreshold: 2,
	}, &now)
	failure := errors.New("push unavailable")

	for range 2 {
		err := breaker.Do(context.Background(), func(context.Context) error { return failure }, func(error) bool { return true })
		if !errors.Is(err, failure) {
			t.Fatalf("Do() error = %v, want push failure", err)
		}
	}
	if got := breaker.State(); got != StateOpen {
		t.Fatalf("state after failures = %q, want %q", got, StateOpen)
	}

	calls := 0
	if err := breaker.Do(context.Background(), func(context.Context) error {
		calls++
		return nil
	}, func(error) bool { return true }); !errors.Is(err, ErrOpen) {
		t.Fatalf("Do() in open state error = %v, want ErrOpen", err)
	}
	if calls != 0 {
		t.Fatalf("underlying calls while open = %d, want 0", calls)
	}

	now = now.Add(time.Minute)
	for range 2 {
		if err := breaker.Do(context.Background(), func(context.Context) error {
			calls++
			return nil
		}, func(error) bool { return true }); err != nil {
			t.Fatalf("half-open probe error = %v", err)
		}
	}
	if got := breaker.State(); got != StateClosed {
		t.Fatalf("state after successful probes = %q, want %q", got, StateClosed)
	}

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &collected); err != nil {
		t.Fatal(err)
	}
	got := transitionCounts(t, collected)
	want := map[string]int64{"open": 1, "half_open": 1, "closed": 1}
	for state, count := range want {
		if got[state] != count {
			t.Errorf("transition count for %q = %d, want %d", state, got[state], count)
		}
	}
}

func TestFailedHalfOpenProbeReopensBreaker(t *testing.T) {
	now := time.Unix(0, 0)
	breaker := newTestBreaker(t, Config{
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		SuccessThreshold: 2,
	}, &now)
	failure := errors.New("push unavailable")
	fail := func(context.Context) error { return failure }
	classifier := func(error) bool { return true }

	if err := breaker.Do(context.Background(), fail, classifier); !errors.Is(err, failure) {
		t.Fatalf("initial Do() error = %v, want push failure", err)
	}
	now = now.Add(time.Minute)
	if err := breaker.Do(context.Background(), fail, classifier); !errors.Is(err, failure) {
		t.Fatalf("half-open Do() error = %v, want push failure", err)
	}
	if got := breaker.State(); got != StateOpen {
		t.Fatalf("state after failed probe = %q, want %q", got, StateOpen)
	}

	calls := 0
	if err := breaker.Do(context.Background(), func(context.Context) error {
		calls++
		return nil
	}, classifier); !errors.Is(err, ErrOpen) {
		t.Fatalf("Do() after failed probe error = %v, want ErrOpen", err)
	}
	if calls != 0 {
		t.Fatalf("underlying calls while reopened = %d, want 0", calls)
	}
}

func TestCanceledHalfOpenProbeDoesNotCountAsSuccess(t *testing.T) {
	now := time.Unix(0, 0)
	breaker := newTestBreaker(t, Config{
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		SuccessThreshold: 1,
	}, &now)
	failure := errors.New("push unavailable")
	if err := breaker.Do(context.Background(), func(context.Context) error { return failure }, func(error) bool {
		return true
	}); !errors.Is(err, failure) {
		t.Fatalf("initial Do() error = %v, want push failure", err)
	}
	now = now.Add(time.Minute)

	ctx, cancel := context.WithCancel(context.Background())
	err := breaker.Do(ctx, func(context.Context) error {
		cancel()
		return context.Canceled
	}, func(error) bool { return true })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled probe error = %v, want context.Canceled", err)
	}
	if got := breaker.State(); got != StateHalfOpen {
		t.Fatalf("state after canceled probe = %q, want %q", got, StateHalfOpen)
	}

	if err := breaker.Do(context.Background(), func(context.Context) error { return nil }, func(error) bool {
		return true
	}); err != nil {
		t.Fatalf("successful probe error = %v, want nil", err)
	}
	if got := breaker.State(); got != StateClosed {
		t.Fatalf("state after successful probe = %q, want %q", got, StateClosed)
	}
}

func TestCanceledClosedCallDoesNotResetFailureSequence(t *testing.T) {
	now := time.Unix(0, 0)
	breaker := newTestBreaker(t, Config{
		FailureThreshold: 2,
		OpenTimeout:      time.Minute,
		SuccessThreshold: 1,
	}, &now)
	failure := errors.New("push unavailable")
	classifier := func(error) bool { return true }

	if err := breaker.Do(context.Background(), func(context.Context) error { return failure }, classifier); !errors.Is(err, failure) {
		t.Fatalf("first Do() error = %v, want push failure", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	err := breaker.Do(ctx, func(context.Context) error {
		cancel()
		return context.Canceled
	}, classifier)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Do() error = %v, want context.Canceled", err)
	}
	if got := breaker.State(); got != StateClosed {
		t.Fatalf("state after canceled call = %q, want %q", got, StateClosed)
	}

	if err := breaker.Do(context.Background(), func(context.Context) error { return failure }, classifier); !errors.Is(err, failure) {
		t.Fatalf("second failing Do() error = %v, want push failure", err)
	}
	if got := breaker.State(); got != StateOpen {
		t.Fatalf("state after consecutive backend failures = %q, want %q", got, StateOpen)
	}
}

func TestHalfOpenLimitsConcurrentProbes(t *testing.T) {
	now := time.Unix(0, 0)
	breaker := newTestBreaker(t, Config{
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		SuccessThreshold: 2,
	}, &now)
	failure := errors.New("push unavailable")
	if err := breaker.Do(context.Background(), func(context.Context) error { return failure }, func(error) bool {
		return true
	}); !errors.Is(err, failure) {
		t.Fatalf("initial Do() error = %v, want push failure", err)
	}
	now = now.Add(time.Minute)

	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- breaker.Do(context.Background(), func(context.Context) error {
				entered <- struct{}{}
				<-release
				return nil
			}, func(error) bool { return true })
		}()
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			close(release)
			wg.Wait()
			t.Fatal("half-open probe did not start")
		}
	}

	calls := 0
	if err := breaker.Do(context.Background(), func(context.Context) error {
		calls++
		return nil
	}, func(error) bool { return true }); !errors.Is(err, ErrOpen) {
		t.Fatalf("extra half-open call error = %v, want ErrOpen", err)
	}
	if calls != 0 {
		t.Fatalf("underlying extra half-open calls = %d, want 0", calls)
	}

	close(release)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Errorf("half-open probe error = %v, want nil", err)
		}
	}
	if got := breaker.State(); got != StateClosed {
		t.Fatalf("state after concurrent probes = %q, want %q", got, StateClosed)
	}
}

func TestFailedHalfOpenProbeKeepsLateSuccessFromClosingBreaker(t *testing.T) {
	now := time.Unix(0, 0)
	breaker := newTestBreaker(t, Config{
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		SuccessThreshold: 2,
	}, &now)
	failure := errors.New("push unavailable")
	if err := breaker.Do(context.Background(), func(context.Context) error { return failure }, func(error) bool {
		return true
	}); !errors.Is(err, failure) {
		t.Fatalf("initial Do() error = %v, want push failure", err)
	}
	now = now.Add(time.Minute)

	probeEntered := make(chan struct{})
	releaseProbe := make(chan struct{})
	probeResult := make(chan error, 1)
	go func() {
		probeResult <- breaker.Do(context.Background(), func(context.Context) error {
			close(probeEntered)
			<-releaseProbe
			return nil
		}, func(error) bool { return true })
	}()
	select {
	case <-probeEntered:
	case <-time.After(time.Second):
		close(releaseProbe)
		t.Fatal("half-open probe did not start")
	}

	if err := breaker.Do(context.Background(), func(context.Context) error { return failure }, func(error) bool {
		return true
	}); !errors.Is(err, failure) {
		close(releaseProbe)
		t.Fatalf("failing probe error = %v, want push failure", err)
	}
	if got := breaker.State(); got != StateOpen {
		close(releaseProbe)
		t.Fatalf("state after failed probe = %q, want %q", got, StateOpen)
	}
	close(releaseProbe)
	if err := <-probeResult; err != nil {
		t.Fatalf("late successful probe error = %v, want nil", err)
	}
	if got := breaker.State(); got != StateOpen {
		t.Fatalf("state after late success = %q, want %q", got, StateOpen)
	}

	calls := 0
	if err := breaker.Do(context.Background(), func(context.Context) error {
		calls++
		return nil
	}, func(error) bool { return true }); !errors.Is(err, ErrOpen) {
		t.Fatalf("request after late success error = %v, want ErrOpen", err)
	}
	if calls != 0 {
		t.Fatalf("calls while reopened = %d, want 0", calls)
	}
}

func TestBreakerDoesNotCountNonFailureAsBackendFailure(t *testing.T) {
	now := time.Unix(0, 0)
	breaker := newTestBreaker(t, Config{
		FailureThreshold: 1,
		OpenTimeout:      time.Minute,
		SuccessThreshold: 1,
	}, &now)
	errClient := errors.New("client error")

	if err := breaker.Do(context.Background(), func(context.Context) error { return errClient }, func(error) bool {
		return false
	}); !errors.Is(err, errClient) {
		t.Fatalf("Do() error = %v, want client error", err)
	}
	if got := breaker.State(); got != StateClosed {
		t.Fatalf("state after non-backend error = %q, want %q", got, StateClosed)
	}
}

func newTestBreaker(t *testing.T, config Config, now *time.Time) *Breaker {
	t.Helper()
	breaker, err := NewWithClock(config, func() time.Time { return *now })
	if err != nil {
		t.Fatalf("NewWithClock() error = %v", err)
	}
	return breaker
}

func useTestMeter(t *testing.T) (*sdkmetric.ManualReader, func()) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	cleanup := func() {
		otel.SetMeterProvider(previous)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Errorf("shutdown meter provider: %v", err)
		}
	}
	return reader, cleanup
}

func transitionCounts(t *testing.T, collected metricdata.ResourceMetrics) map[string]int64 {
	t.Helper()
	for _, scope := range collected.ScopeMetrics {
		for _, current := range scope.Metrics {
			if current.Name != "tripgo.circuitbreaker.transitions" {
				continue
			}
			sum, ok := current.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("transition metric data = %T, want counter sum", current.Data)
			}
			counts := make(map[string]int64, len(sum.DataPoints))
			for _, point := range sum.DataPoints {
				state, ok := point.Attributes.Value(attribute.Key("state"))
				if !ok {
					t.Fatal("transition metric is missing state attribute")
				}
				counts[state.AsString()] = point.Value
			}
			return counts
		}
	}
	t.Fatal("circuit breaker transition metric was not collected")
	return nil
}
