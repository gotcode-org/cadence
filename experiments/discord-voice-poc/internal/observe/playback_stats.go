package observe

import "sync"

// PlaybackStatsSnapshot is an immutable point-in-time view of per-guild playback
// lifecycle and provider health metrics.
type PlaybackStatsSnapshot struct {
	TracksStarted          uint64
	TracksFinished         uint64
	TracksSkipped          uint64
	TracksStopped          uint64
	TracksFailed           uint64
	TracksDetached         uint64
	ProviderErrors         uint64
	ProviderStalls         uint64
	StuckSourceCloses      uint64
	StuckProviderCalls     uint64
	StuckObserverCallbacks uint64
	DroppedObserverEvents  uint64
	RetiringStreams        int
}

// PlaybackMetrics tracks concurrency-safe per-guild track lifecycle counters,
// provider error/stall counters, and active retiring stream counts.
type PlaybackMetrics struct {
	mu                     sync.Mutex
	tracksStarted          uint64
	tracksFinished         uint64
	tracksSkipped          uint64
	tracksStopped          uint64
	tracksFailed           uint64
	tracksDetached         uint64
	providerErrors         uint64
	providerStalls         uint64
	stuckSourceCloses      uint64
	stuckProviderCalls     uint64
	stuckObserverCallbacks uint64
	droppedObserverEvents  uint64
	retiringStreams        int
}

// NewPlaybackMetrics creates a new per-guild PlaybackMetrics collector.
func NewPlaybackMetrics() *PlaybackMetrics {
	return &PlaybackMetrics{}
}

// RecordTrackStarted increments the started-track counter.
func (m *PlaybackMetrics) RecordTrackStarted() {
	m.mu.Lock()
	m.tracksStarted++
	m.mu.Unlock()
}

// RecordTrackFinished increments the cleanly completed track counter.
func (m *PlaybackMetrics) RecordTrackFinished() {
	m.mu.Lock()
	m.tracksFinished++
	m.mu.Unlock()
}

// RecordTrackSkipped increments the skipped-track counter.
func (m *PlaybackMetrics) RecordTrackSkipped() {
	m.mu.Lock()
	m.tracksSkipped++
	m.mu.Unlock()
}

// RecordTrackStopped increments the explicitly stopped track counter.
func (m *PlaybackMetrics) RecordTrackStopped() {
	m.mu.Lock()
	m.tracksStopped++
	m.mu.Unlock()
}

// RecordTrackFailed increments the failed-track counter.
func (m *PlaybackMetrics) RecordTrackFailed() {
	m.mu.Lock()
	m.tracksFailed++
	m.mu.Unlock()
}

// RecordTrackDetached increments the detached-track counter.
func (m *PlaybackMetrics) RecordTrackDetached() {
	m.mu.Lock()
	m.tracksDetached++
	m.mu.Unlock()
}

// RecordProviderError increments the provider error counter.
func (m *PlaybackMetrics) RecordProviderError() {
	m.mu.Lock()
	m.providerErrors++
	m.mu.Unlock()
}

// RecordProviderStall increments the provider stall counter.
func (m *PlaybackMetrics) RecordProviderStall() {
	m.mu.Lock()
	m.providerStalls++
	m.mu.Unlock()
}

// RecordStuckSourceClose increments the counter for source closes that exceeded teardown bounds.
func (m *PlaybackMetrics) RecordStuckSourceClose() {
	m.mu.Lock()
	m.stuckSourceCloses++
	m.mu.Unlock()
}

// RecordStuckProviderCall increments the counter for provider calls that exceeded bounds.
func (m *PlaybackMetrics) RecordStuckProviderCall() {
	m.mu.Lock()
	m.stuckProviderCalls++
	m.mu.Unlock()
}

// RecordStuckObserverCallback increments the counter for observer callbacks that exceeded shutdown bounds.
func (m *PlaybackMetrics) RecordStuckObserverCallback() {
	m.mu.Lock()
	m.stuckObserverCallbacks++
	m.mu.Unlock()
}

// RecordDroppedObserverEvent increments the counter for dropped best-effort observer notifications.
func (m *PlaybackMetrics) RecordDroppedObserverEvent() {
	m.mu.Lock()
	m.droppedObserverEvents++
	m.mu.Unlock()
}

// IncRetiringStreams increments the retiring-streams gauge by 1.
func (m *PlaybackMetrics) IncRetiringStreams() {
	m.mu.Lock()
	m.retiringStreams++
	m.mu.Unlock()
}

// DecRetiringStreams decrements the retiring-streams gauge by 1, clamping at 0.
func (m *PlaybackMetrics) DecRetiringStreams() {
	m.mu.Lock()
	if m.retiringStreams > 0 {
		m.retiringStreams--
	}
	m.mu.Unlock()
}

// SetRetiringStreams sets the retiring-streams gauge, clamping negative values to 0.
func (m *PlaybackMetrics) SetRetiringStreams(n int) {
	if n < 0 {
		n = 0
	}
	m.mu.Lock()
	m.retiringStreams = n
	m.mu.Unlock()
}

// Snapshot returns an immutable value copy of all playback metrics.
func (m *PlaybackMetrics) Snapshot() PlaybackStatsSnapshot {
	m.mu.Lock()
	snap := PlaybackStatsSnapshot{
		TracksStarted:          m.tracksStarted,
		TracksFinished:         m.tracksFinished,
		TracksSkipped:          m.tracksSkipped,
		TracksStopped:          m.tracksStopped,
		TracksFailed:           m.tracksFailed,
		TracksDetached:         m.tracksDetached,
		ProviderErrors:         m.providerErrors,
		ProviderStalls:         m.providerStalls,
		StuckSourceCloses:      m.stuckSourceCloses,
		StuckProviderCalls:     m.stuckProviderCalls,
		StuckObserverCallbacks: m.stuckObserverCallbacks,
		DroppedObserverEvents:  m.droppedObserverEvents,
		RetiringStreams:        m.retiringStreams,
	}
	m.mu.Unlock()
	return snap
}

// Reset zeroes all counters and the retiring-streams gauge.
func (m *PlaybackMetrics) Reset() {
	m.mu.Lock()
	m.tracksStarted = 0
	m.tracksFinished = 0
	m.tracksSkipped = 0
	m.tracksStopped = 0
	m.tracksFailed = 0
	m.tracksDetached = 0
	m.providerErrors = 0
	m.providerStalls = 0
	m.stuckSourceCloses = 0
	m.stuckProviderCalls = 0
	m.stuckObserverCallbacks = 0
	m.droppedObserverEvents = 0
	m.retiringStreams = 0
	m.mu.Unlock()
}
