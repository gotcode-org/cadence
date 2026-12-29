package observe

import (
	"log/slog"
	"maps"
	"math"
	"os"
	"runtime"
	"slices"
	"sync"
	"time"
)

// DefaultLatenessWindow bounds the number of recent frame-lateness samples retained per guild.
const DefaultLatenessWindow = 512

// SenderStatsSnapshot is an immutable point-in-time view of a guild AudioSender's metrics.
type SenderStatsSnapshot struct {
	FramesSent        uint64
	SilenceFramesSent uint64
	DAVEHeldTicks     uint64
	UnderrunTicks     uint64
	DroppedFrames     uint64
	ResyncCount       uint64
	EncodeErrors      uint64
	WriteErrors       uint64
	LatenessSamples   int
	LatenessP50       time.Duration
	LatenessP99       time.Duration
	LatenessMax       time.Duration
}

// SenderMetrics tracks bounded, concurrency-safe per-guild audio delivery counters and
// frame-lateness percentiles.
type SenderMetrics struct {
	mu                sync.Mutex
	framesSent        uint64
	silenceFramesSent uint64
	daveHeldTicks     uint64
	underrunTicks     uint64
	droppedFrames     uint64
	resyncCount       uint64
	encodeErrors      uint64
	writeErrors       uint64

	lateness      [DefaultLatenessWindow]time.Duration
	latenessIdx   int
	latenessCount int
	latenessMax   time.Duration
}

// NewSenderMetrics creates a new per-guild SenderMetrics collector.
func NewSenderMetrics() *SenderMetrics {
	return &SenderMetrics{}
}

// RecordFrameSent records a transmitted Opus frame and its scheduling lateness.
func (m *SenderMetrics) RecordFrameSent(lateness time.Duration) {
	if lateness < 0 {
		lateness = 0
	}
	m.mu.Lock()
	m.framesSent++
	m.lateness[m.latenessIdx] = lateness
	m.latenessIdx = (m.latenessIdx + 1) % DefaultLatenessWindow
	if m.latenessCount < DefaultLatenessWindow {
		m.latenessCount++
	}
	if lateness > m.latenessMax {
		m.latenessMax = lateness
	}
	m.mu.Unlock()
}

// RecordSilenceFrame increments the transmitted silence frame counter.
func (m *SenderMetrics) RecordSilenceFrame() {
	m.mu.Lock()
	m.silenceFramesSent++
	m.mu.Unlock()
}

// RecordDAVEHeld increments the counter for ticks held while DAVE was not ready.
func (m *SenderMetrics) RecordDAVEHeld() {
	m.mu.Lock()
	m.daveHeldTicks++
	m.mu.Unlock()
}

// RecordUnderrun increments the counter for pacing ticks where no active track frame was ready.
func (m *SenderMetrics) RecordUnderrun() {
	m.mu.Lock()
	m.underrunTicks++
	m.mu.Unlock()
}

// RecordDroppedFrame increments the dropped frame counter.
func (m *SenderMetrics) RecordDroppedFrame() {
	m.mu.Lock()
	m.droppedFrames++
	m.mu.Unlock()
}

// RecordResync increments the monotonic pacing resync counter.
func (m *SenderMetrics) RecordResync() {
	m.mu.Lock()
	m.resyncCount++
	m.mu.Unlock()
}

// RecordEncodeError increments the Opus encoding error counter.
func (m *SenderMetrics) RecordEncodeError() {
	m.mu.Lock()
	m.encodeErrors++
	m.mu.Unlock()
}

// RecordWriteError increments the UDP write error counter.
func (m *SenderMetrics) RecordWriteError() {
	m.mu.Lock()
	m.writeErrors++
	m.mu.Unlock()
}

// Snapshot returns an immutable copy of all counters and bounded lateness percentiles.
func (m *SenderMetrics) Snapshot() SenderStatsSnapshot {
	m.mu.Lock()
	snap := SenderStatsSnapshot{
		FramesSent:        m.framesSent,
		SilenceFramesSent: m.silenceFramesSent,
		DAVEHeldTicks:     m.daveHeldTicks,
		UnderrunTicks:     m.underrunTicks,
		DroppedFrames:     m.droppedFrames,
		ResyncCount:       m.resyncCount,
		EncodeErrors:      m.encodeErrors,
		WriteErrors:       m.writeErrors,
		LatenessSamples:   m.latenessCount,
		LatenessMax:       m.latenessMax,
	}
	var buf [DefaultLatenessWindow]time.Duration
	samples := buf[:m.latenessCount]
	copy(samples, m.lateness[:m.latenessCount])
	m.mu.Unlock()

	if len(samples) > 0 {
		slices.Sort(samples)
		snap.LatenessP50 = nearestRankPercentile(samples, 50)
		snap.LatenessP99 = nearestRankPercentile(samples, 99)
	}
	return snap
}

// Reset zeroes all counters and clears the lateness ring buffer.
func (m *SenderMetrics) Reset() {
	m.mu.Lock()
	m.framesSent = 0
	m.silenceFramesSent = 0
	m.daveHeldTicks = 0
	m.underrunTicks = 0
	m.droppedFrames = 0
	m.resyncCount = 0
	m.encodeErrors = 0
	m.writeErrors = 0
	m.lateness = [DefaultLatenessWindow]time.Duration{}
	m.latenessIdx = 0
	m.latenessCount = 0
	m.latenessMax = 0
	m.mu.Unlock()
}

func nearestRankPercentile(sorted []time.Duration, pct int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(float64(pct)/100.0*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// RuntimeSnapshot captures bounded process resource metrics alongside per-guild sender stats.
type RuntimeSnapshot struct {
	Timestamp      time.Time
	Goroutines     int
	HeapAllocBytes uint64
	HeapInuseBytes uint64
	HeapObjects    uint64
	NumGC          uint32
	OpenFDs        int
	FDSupported    bool
	Guilds         map[string]SenderStatsSnapshot
}

// CollectRuntimeSnapshot samples Go runtime memory/goroutines, open FDs (on Linux),
// and a defensive copy of per-guild sender statistics.
func CollectRuntimeSnapshot(forceGC bool, guildStats map[string]SenderStatsSnapshot) RuntimeSnapshot {
	if forceGC {
		runtime.GC()
	}

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	openFDs, fdSupported := countOpenFDs()

	var guildsCopy map[string]SenderStatsSnapshot
	if len(guildStats) > 0 {
		guildsCopy = maps.Clone(guildStats)
	}

	return RuntimeSnapshot{
		Timestamp:      time.Now().UTC(),
		Goroutines:     runtime.NumGoroutine(),
		HeapAllocBytes: ms.HeapAlloc,
		HeapInuseBytes: ms.HeapInuse,
		HeapObjects:    ms.HeapObjects,
		NumGC:          ms.NumGC,
		OpenFDs:        openFDs,
		FDSupported:    fdSupported,
		Guilds:         guildsCopy,
	}
}

// LogAttrs formats safe runtime metrics as structured slog attributes.
func (r RuntimeSnapshot) LogAttrs() []slog.Attr {
	return []slog.Attr{
		slog.Time("ts", r.Timestamp),
		slog.Int("goroutines", r.Goroutines),
		slog.Uint64("heap_alloc_bytes", r.HeapAllocBytes),
		slog.Uint64("heap_inuse_bytes", r.HeapInuseBytes),
		slog.Uint64("heap_objects", r.HeapObjects),
		slog.Uint64("num_gc", uint64(r.NumGC)),
		slog.Int("open_fds", r.OpenFDs),
		slog.Bool("fd_supported", r.FDSupported),
		slog.Int("active_guilds", len(r.Guilds)),
	}
}

func countOpenFDs() (int, bool) {
	if runtime.GOOS != "linux" {
		return -1, false
	}
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1, false
	}
	return len(entries), true
}
