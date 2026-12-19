package observe

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestSenderMetricsCountersPercentilesAndRingWrap(t *testing.T) {
	m := NewSenderMetrics()

	// Negative lateness clamps to 0.
	m.RecordFrameSent(-5 * time.Millisecond)
	snap := m.Snapshot()
	if snap.FramesSent != 1 || snap.LatenessMax != 0 || snap.LatenessP50 != 0 || snap.LatenessP99 != 0 {
		t.Fatalf("unexpected snapshot after negative lateness: %+v", snap)
	}

	m.RecordSilenceFrame()
	m.RecordDAVEHeld()
	m.RecordDroppedFrame()
	m.RecordResync()
	m.RecordEncodeError()
	m.RecordWriteError()

	// Feed 2000 samples (> DefaultLatenessWindow) to confirm ring bounds and percentile math.
	m.Reset()
	for i := 1; i <= 2000; i++ {
		m.RecordFrameSent(time.Duration(i) * time.Microsecond)
	}

	snap = m.Snapshot()
	if snap.FramesSent != 2000 {
		t.Fatalf("FramesSent = %d, want 2000", snap.FramesSent)
	}
	if snap.LatenessSamples != DefaultLatenessWindow {
		t.Fatalf("LatenessSamples = %d, want %d", snap.LatenessSamples, DefaultLatenessWindow)
	}
	if snap.LatenessMax != 2000*time.Microsecond {
		t.Fatalf("LatenessMax = %v, want 2000µs", snap.LatenessMax)
	}
	// Last 512 samples are 1489..2000 us.
	// P50 index = ceil(0.50*512)-1 = 255 -> 1489 + 255 = 1744 us.
	// P99 index = ceil(0.99*512)-1 = 506 -> 1489 + 506 = 1995 us.
	if snap.LatenessP50 != 1744*time.Microsecond {
		t.Fatalf("LatenessP50 = %v, want 1744µs", snap.LatenessP50)
	}
	if snap.LatenessP99 != 1995*time.Microsecond {
		t.Fatalf("LatenessP99 = %v, want 1995µs", snap.LatenessP99)
	}

	m.RecordSilenceFrame()
	m.RecordDAVEHeld()
	m.RecordDroppedFrame()
	m.RecordResync()
	m.RecordEncodeError()
	m.RecordWriteError()
	snap = m.Snapshot()
	if snap.SilenceFramesSent != 1 || snap.DAVEHeldTicks != 1 || snap.DroppedFrames != 1 ||
		snap.ResyncCount != 1 || snap.EncodeErrors != 1 || snap.WriteErrors != 1 {
		t.Fatalf("unexpected error/event counters: %+v", snap)
	}

	m.Reset()
	snap = m.Snapshot()
	if snap != (SenderStatsSnapshot{}) {
		t.Fatalf("expected zero snapshot after Reset(), got %+v", snap)
	}
}

func TestSenderMetricsConcurrency(t *testing.T) {
	m := NewSenderMetrics()
	var wg sync.WaitGroup

	for w := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 250 {
				m.RecordFrameSent(time.Duration(i+id) * time.Microsecond)
				if i%10 == 0 {
					m.RecordDAVEHeld()
					_ = m.Snapshot()
				}
			}
		}(w)
	}
	wg.Wait()

	snap := m.Snapshot()
	if snap.FramesSent != 1000 {
		t.Fatalf("FramesSent = %d, want 1000", snap.FramesSent)
	}
	if snap.DAVEHeldTicks != 100 {
		t.Fatalf("DAVEHeldTicks = %d, want 100", snap.DAVEHeldTicks)
	}
}

func TestCollectRuntimeSnapshotAndMapIsolation(t *testing.T) {
	before := CollectRuntimeSnapshot(false, nil)
	if before.Goroutines <= 0 || before.HeapAllocBytes == 0 || before.HeapInuseBytes == 0 {
		t.Fatalf("invalid baseline runtime snapshot: %+v", before)
	}
	if runtime.GOOS == "linux" {
		if !before.FDSupported || before.OpenFDs <= 0 {
			t.Fatalf("expected Linux FD count > 0, got supported=%t fds=%d", before.FDSupported, before.OpenFDs)
		}
	}

	guilds := map[string]SenderStatsSnapshot{
		"guildA": {FramesSent: 42, LatenessP99: 2 * time.Millisecond},
	}
	after := CollectRuntimeSnapshot(true, guilds)
	if after.NumGC <= before.NumGC {
		t.Fatalf("expected NumGC to increment after forceGC=true: before=%d after=%d", before.NumGC, after.NumGC)
	}

	// Mutating caller map must not mutate snapshot.
	guilds["guildA"] = SenderStatsSnapshot{FramesSent: 999}
	guilds["guildB"] = SenderStatsSnapshot{FramesSent: 1}
	if len(after.Guilds) != 1 || after.Guilds["guildA"].FramesSent != 42 {
		t.Fatalf("snapshot map was mutated via caller map: %+v", after.Guilds)
	}

	attrs := after.LogAttrs()
	if len(attrs) != 9 {
		t.Fatalf("LogAttrs() len = %d, want 9", len(attrs))
	}
}
