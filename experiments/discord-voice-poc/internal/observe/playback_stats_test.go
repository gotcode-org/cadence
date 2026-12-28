package observe

import (
	"sync"
	"testing"
)

func TestPlaybackMetricsCountersGaugeAndReset(t *testing.T) {
	m := NewPlaybackMetrics()

	m.RecordTrackStarted()
	m.RecordTrackFinished()
	m.RecordTrackSkipped()
	m.RecordTrackStopped()
	m.RecordTrackFailed()
	m.RecordTrackDetached()
	m.RecordProviderError()
	m.RecordProviderStall()
	m.RecordStuckSourceClose()
	m.RecordStuckProviderCall()
	m.RecordStuckObserverCallback()
	m.RecordDroppedObserverEvent()

	m.IncRetiringStreams()
	m.IncRetiringStreams()
	m.DecRetiringStreams()
	if snap := m.Snapshot(); snap.RetiringStreams != 1 {
		t.Fatalf("RetiringStreams = %d, want 1", snap.RetiringStreams)
	}
	m.DecRetiringStreams()
	m.DecRetiringStreams() // clamps at 0
	if snap := m.Snapshot(); snap.RetiringStreams != 0 {
		t.Fatalf("clamped RetiringStreams = %d, want 0", snap.RetiringStreams)
	}

	m.SetRetiringStreams(-5)
	if snap := m.Snapshot(); snap.RetiringStreams != 0 {
		t.Fatalf("SetRetiringStreams(-5) = %d, want 0", snap.RetiringStreams)
	}
	m.SetRetiringStreams(3)

	snap := m.Snapshot()
	want := PlaybackStatsSnapshot{
		TracksStarted:          1,
		TracksFinished:         1,
		TracksSkipped:          1,
		TracksStopped:          1,
		TracksFailed:           1,
		TracksDetached:         1,
		ProviderErrors:         1,
		ProviderStalls:         1,
		StuckSourceCloses:      1,
		StuckProviderCalls:     1,
		StuckObserverCallbacks: 1,
		DroppedObserverEvents:  1,
		RetiringStreams:        3,
	}
	if snap != want {
		t.Fatalf("Snapshot() = %+v, want %+v", snap, want)
	}

	// Subsequent mutations must not affect the previously returned value snapshot.
	m.RecordTrackStarted()
	m.SetRetiringStreams(9)
	if snap != want {
		t.Fatalf("returned snapshot mutated after subsequent writes: %+v", snap)
	}

	m.Reset()
	if got := m.Snapshot(); got != (PlaybackStatsSnapshot{}) {
		t.Fatalf("Snapshot() after Reset() = %+v, want zero", got)
	}
}

func TestPlaybackMetricsConcurrency(t *testing.T) {
	m := NewPlaybackMetrics()
	var wg sync.WaitGroup

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 250 {
				m.RecordTrackStarted()
				m.RecordTrackFinished()
				m.RecordTrackSkipped()
				m.RecordTrackStopped()
				m.RecordTrackFailed()
				m.RecordTrackDetached()
				m.RecordProviderError()
				m.RecordProviderStall()
				m.RecordStuckSourceClose()
				m.RecordStuckProviderCall()
				m.RecordStuckObserverCallback()
				m.RecordDroppedObserverEvent()
				m.IncRetiringStreams()
				m.DecRetiringStreams()
				if i%10 == 0 {
					_ = m.Snapshot()
				}
			}
		}()
	}
	wg.Wait()

	snap := m.Snapshot()
	if snap.TracksStarted != 1000 || snap.TracksFinished != 1000 || snap.TracksSkipped != 1000 ||
		snap.TracksStopped != 1000 || snap.TracksFailed != 1000 || snap.TracksDetached != 1000 ||
		snap.ProviderErrors != 1000 || snap.ProviderStalls != 1000 || snap.StuckSourceCloses != 1000 ||
		snap.StuckProviderCalls != 1000 || snap.StuckObserverCallbacks != 1000 ||
		snap.DroppedObserverEvents != 1000 || snap.RetiringStreams != 0 {
		t.Fatalf("unexpected concurrent playback snapshot: %+v", snap)
	}
}

func TestSenderMetricsUnderrunTicks(t *testing.T) {
	m := NewSenderMetrics()
	var wg sync.WaitGroup

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 100 {
				m.RecordUnderrun()
				if i%10 == 0 {
					_ = m.Snapshot()
				}
			}
		}()
	}
	wg.Wait()

	if got := m.Snapshot().UnderrunTicks; got != 400 {
		t.Fatalf("UnderrunTicks = %d, want 400", got)
	}

	m.Reset()
	if got := m.Snapshot().UnderrunTicks; got != 0 {
		t.Fatalf("UnderrunTicks after Reset = %d, want 0", got)
	}
}

func TestPlaybackMetricsConcurrentResetAndRetiringUnderflow(t *testing.T) {
	m := NewPlaybackMetrics()
	var wg sync.WaitGroup

	// Concurrent counter/gauge writers including unpaired DecRetiringStreams and negative SetRetiringStreams.
	for w := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 300 {
				m.RecordTrackStarted()
				m.RecordTrackFailed()
				m.IncRetiringStreams()
				m.DecRetiringStreams()
				m.DecRetiringStreams() // intentional unpaired decrement
				m.DecRetiringStreams()
				if i%7 == 0 {
					m.SetRetiringStreams(-10)
				} else if i%11 == 0 {
					m.SetRetiringStreams(id + 1)
				}
			}
		}(w)
	}

	// Concurrent Reset callers.
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 150 {
				m.Reset()
			}
		}()
	}

	// Concurrent Snapshot readers verifying RetiringStreams never underflows negative.
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 300 {
				snap := m.Snapshot()
				if snap.RetiringStreams < 0 {
					t.Errorf("RetiringStreams underflowed negative: %d", snap.RetiringStreams)
					return
				}
			}
		}()
	}

	wg.Wait()

	m.Reset()
	if got := m.Snapshot(); got != (PlaybackStatsSnapshot{}) {
		t.Fatalf("Snapshot() after final Reset() = %+v, want zero", got)
	}
}

func TestSenderMetricsConcurrentUnderrunAndReset(t *testing.T) {
	m := NewSenderMetrics()
	var wg sync.WaitGroup

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 250 {
				m.RecordUnderrun()
			}
		}()
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 150 {
				_ = m.Snapshot()
				m.Reset()
			}
		}()
	}

	wg.Wait()

	m.Reset()
	if got := m.Snapshot(); got != (SenderStatsSnapshot{}) {
		t.Fatalf("SenderMetrics.Snapshot() after final Reset() = %+v, want zero", got)
	}
}
