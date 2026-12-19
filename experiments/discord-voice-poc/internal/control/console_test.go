package control

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/dave"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/voice"
)

type recordedCall struct {
	op        string
	guildID   snowflake.ID
	channelID snowflake.ID
	freqHz    float64
	forceGC   bool
}

type fakeController struct {
	mu          sync.Mutex
	calls       []recordedCall
	snapshots   []voice.SessionSnapshot
	epochCode   string
	epochErr    error
	waitDur     time.Duration
	waitErr     error
	runtimeSnap observe.RuntimeSnapshot
	onJoin      func(ctx context.Context, guildID, channelID snowflake.ID) error
	onMove      func(ctx context.Context, guildID, channelID snowflake.ID) error
	onLeave     func(ctx context.Context, guildID snowflake.ID) error
}

func (f *fakeController) Join(ctx context.Context, guildID, channelID snowflake.ID) error {
	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{op: "join", guildID: guildID, channelID: channelID})
	fn := f.onJoin
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, guildID, channelID)
	}
	return nil
}

func (f *fakeController) Move(ctx context.Context, guildID, channelID snowflake.ID) error {
	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{op: "move", guildID: guildID, channelID: channelID})
	fn := f.onMove
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, guildID, channelID)
	}
	return nil
}

func (f *fakeController) Skip(guildID snowflake.ID, freqHz float64) error {
	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{op: "skip", guildID: guildID, freqHz: freqHz})
	f.mu.Unlock()
	return nil
}

func (f *fakeController) Pause(guildID snowflake.ID) error {
	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{op: "pause", guildID: guildID})
	f.mu.Unlock()
	return nil
}

func (f *fakeController) Resume(guildID snowflake.ID) error {
	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{op: "resume", guildID: guildID})
	f.mu.Unlock()
	return nil
}

func (f *fakeController) Leave(ctx context.Context, guildID snowflake.ID) error {
	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{op: "leave", guildID: guildID})
	fn := f.onLeave
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, guildID)
	}
	return nil
}

func (f *fakeController) Status() []voice.SessionSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, recordedCall{op: "status"})
	return append([]voice.SessionSnapshot(nil), f.snapshots...)
}

func (f *fakeController) EpochCode(ctx context.Context, guildID snowflake.ID) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, recordedCall{op: "epoch_code", guildID: guildID})
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return f.epochCode, f.epochErr
}

func (f *fakeController) WaitDAVEReady(ctx context.Context, guildID snowflake.ID) (time.Duration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, recordedCall{op: "wait_dave_ready", guildID: guildID})
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return f.waitDur, f.waitErr
}

func (f *fakeController) RuntimeSnapshot(forceGC bool) observe.RuntimeSnapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, recordedCall{op: "stats", forceGC: forceGC})
	return f.runtimeSnap
}

func testPresets() []config.GuildPreset {
	return []config.GuildPreset{
		{
			Label:      "A",
			GuildID:    1001,
			Channels:   []snowflake.ID{1011, 1012},
			ToneHz:     440,
			SkipToneHz: 550,
		},
		{
			Label:      "B",
			GuildID:    2001,
			Channels:   []snowflake.ID{2011},
			ToneHz:     660,
			SkipToneHz: 770,
		},
	}
}

func TestNewConsoleValidation(t *testing.T) {
	var in, out bytes.Buffer
	ctrl := &fakeController{}

	if _, err := NewConsole(nil, &out, ctrl, Options{}); !errors.Is(err, ErrNilInput) {
		t.Fatalf("nil in = %v, want ErrNilInput", err)
	}
	if _, err := NewConsole(&in, nil, ctrl, Options{}); !errors.Is(err, ErrNilOutput) {
		t.Fatalf("nil out = %v, want ErrNilOutput", err)
	}
	if _, err := NewConsole(&in, &out, nil, Options{}); !errors.Is(err, ErrNilController) {
		t.Fatalf("nil ctrl = %v, want ErrNilController", err)
	}
	if _, err := NewConsole(&in, &out, ctrl, Options{CommandTimeout: -time.Second}); err == nil {
		t.Fatalf("expected error for negative CommandTimeout")
	}
	if _, err := NewConsole(&in, &out, ctrl, Options{DefaultAltFreqHz: -1}); err == nil {
		t.Fatalf("expected error for negative DefaultAltFreqHz")
	}
}

func TestConsoleScriptedCommandsAndPresetResolution(t *testing.T) {
	script := strings.Join([]string{
		"# comment line",
		"",
		"help",
		"join A",
		"join b B1",
		"join 3001 3011",
		"move a A2",
		"move 1001 1",
		"skip a",
		"skip B 880",
		"pause a",
		"resume a",
		"status",
		"dave A wait",
		"stats gc",
		"sleep 1ms",
		"leave a",
		"leave 2001",
		"quit",
		"join B", // unreachable after quit
	}, "\n")

	ctrl := &fakeController{
		snapshots: []voice.SessionSnapshot{
			{
				GuildID:             1001,
				ChannelID:           1011,
				State:               voice.StatePlaying,
				FrequencyHz:         550,
				VoiceServerEndpoint: "us-east1.discord.media:443",
				DAVEAvailable:       true,
				DAVE: dave.Snapshot{
					ProtocolVersion: 1,
					ProtocolReady:   true,
					E2EEActive:      true,
					EpochID:         2,
					Stats: dave.Stats{
						CommitsProcessed:  1,
						WelcomesJoined:    1,
						TransitionWindows: 1,
					},
				},
				Stats: observe.SenderStatsSnapshot{
					FramesSent:  150,
					LatenessP99: 2 * time.Millisecond,
				},
			},
		},
		epochCode: "11111 22222 33333 44444 55555 66666",
		waitDur:   45 * time.Millisecond,
		runtimeSnap: observe.RuntimeSnapshot{
			Timestamp:      time.Unix(1700000000, 0).UTC(),
			Goroutines:     12,
			HeapAllocBytes: 1024,
			HeapInuseBytes: 2048,
			NumGC:          3,
			OpenFDs:        9,
			FDSupported:    true,
			Guilds: map[string]observe.SenderStatsSnapshot{
				"1001": {FramesSent: 150, LatenessP50: time.Millisecond, LatenessP99: 2 * time.Millisecond, LatenessMax: 3 * time.Millisecond},
			},
		},
	}

	var out bytes.Buffer
	con, err := NewConsole(strings.NewReader(script), &out, ctrl, Options{Presets: testPresets()})
	if err != nil {
		t.Fatalf("NewConsole: %v", err)
	}
	if err := con.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}

	wantCalls := []recordedCall{
		{op: "join", guildID: 1001, channelID: 1011},
		{op: "join", guildID: 2001, channelID: 2011},
		{op: "join", guildID: 3001, channelID: 3011},
		{op: "move", guildID: 1001, channelID: 1012},
		{op: "move", guildID: 1001, channelID: 1011},
		{op: "skip", guildID: 1001, freqHz: 550},
		{op: "skip", guildID: 2001, freqHz: 880},
		{op: "pause", guildID: 1001},
		{op: "resume", guildID: 1001},
		{op: "status"},
		{op: "wait_dave_ready", guildID: 1001},
		{op: "status"},
		{op: "epoch_code", guildID: 1001},
		{op: "stats", forceGC: true},
		{op: "leave", guildID: 1001},
		{op: "leave", guildID: 2001},
	}

	ctrl.mu.Lock()
	gotCalls := append([]recordedCall(nil), ctrl.calls...)
	ctrl.mu.Unlock()

	if len(gotCalls) != len(wantCalls) {
		t.Fatalf("calls len = %d (%+v), want %d (%+v)", len(gotCalls), gotCalls, len(wantCalls), wantCalls)
	}
	for i := range wantCalls {
		if gotCalls[i] != wantCalls[i] {
			t.Fatalf("call[%d] = %+v, want %+v", i, gotCalls[i], wantCalls[i])
		}
	}

	outStr := out.String()
	for _, want := range []string{
		"joined guild=1001 channel=1011",
		"moved guild=1001 channel=1012",
		"skipped guild=1001 freq_hz=550.0",
		"state=playing",
		"e2ee=true epoch=2",
		`epoch_code="11111 22222 33333 44444 55555 66666"`,
		"wait_ready=45ms",
		"goroutines=12",
		"slept 1ms",
		"bye",
	} {
		if !strings.Contains(outStr, want) {
			t.Fatalf("expected %q in console output:\n%s", want, outStr)
		}
	}
}

func TestConsoleErrorsEOFCommandTimeoutAndCancellation(t *testing.T) {
	t.Run("errors continue until EOF without failing Run", func(t *testing.T) {
		script := strings.Join([]string{
			"unknown_cmd",
			"join",
			"join 9999",
			"move A 999", // Wait: valid snowflake 999; check missing alias:
			"move A bad_alias",
			"skip A nope",
			"sleep -5ms",
			"dave 9999",
			"status",
		}, "\n")
		ctrl := &fakeController{}
		var out bytes.Buffer
		con, err := NewConsole(strings.NewReader(script), &out, ctrl, Options{Presets: testPresets()})
		if err != nil {
			t.Fatalf("NewConsole: %v", err)
		}
		if err := con.Run(context.Background()); err != nil {
			t.Fatalf("Run at EOF = %v, want nil", err)
		}
		outStr := out.String()
		for _, want := range []string{
			`unknown command "unknown_cmd"`,
			"usage: join",
			"no default preset channel",
			`invalid channel alias or snowflake "bad_alias"`,
			`invalid frequency "nope"`,
			"sleep duration must be positive",
			"guild session not found",
			"no active guild sessions",
		} {
			if !strings.Contains(outStr, want) {
				t.Fatalf("expected %q in output:\n%s", want, outStr)
			}
		}
	})

	t.Run("bounded command timeout cancels slow Join", func(t *testing.T) {
		var deadlineObserved bool
		ctrl := &fakeController{
			onJoin: func(ctx context.Context, _, _ snowflake.ID) error {
				_, deadlineObserved = ctx.Deadline()
				<-ctx.Done()
				return ctx.Err()
			},
		}
		var out bytes.Buffer
		con, err := NewConsole(strings.NewReader("join A\n"), &out, ctrl, Options{
			Presets:        testPresets(),
			CommandTimeout: 25 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewConsole: %v", err)
		}
		if err := con.Run(context.Background()); err != nil {
			t.Fatalf("Run = %v, want nil on EOF", err)
		}
		if !deadlineObserved {
			t.Fatalf("expected Join context to carry bounded deadline")
		}
		if !strings.Contains(out.String(), "context deadline exceeded") {
			t.Fatalf("expected context deadline exceeded in output, got:\n%s", out.String())
		}
	})

	t.Run("context cancellation interrupts sleep cleanly", func(t *testing.T) {
		ctrl := &fakeController{}
		var out bytes.Buffer
		con, err := NewConsole(strings.NewReader("sleep 5s\n"), &out, ctrl, Options{})
		if err != nil {
			t.Fatalf("NewConsole: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := con.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run during canceled sleep = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("dave reports ErrNoActiveEpoch safely", func(t *testing.T) {
		ctrl := &fakeController{
			snapshots: []voice.SessionSnapshot{{GuildID: 1001, State: voice.StatePlaying}},
			epochErr:  dave.ErrNoActiveEpoch,
		}
		var out bytes.Buffer
		con, err := NewConsole(strings.NewReader("dave 1001\n"), &out, ctrl, Options{})
		if err != nil {
			t.Fatalf("NewConsole: %v", err)
		}
		if err := con.Run(context.Background()); err != nil {
			t.Fatalf("Run = %v", err)
		}
		if !strings.Contains(out.String(), "epoch_code=none(no_active_epoch)") {
			t.Fatalf("expected epoch_code=none(no_active_epoch), got:\n%s", out.String())
		}
	})
}

func TestConsoleDAVEWaitTimeoutStillPrintsDiagnostics(t *testing.T) {
	ctrl := &fakeController{
		waitErr:  context.DeadlineExceeded,
		epochErr: dave.ErrNoActiveEpoch,
		snapshots: []voice.SessionSnapshot{
			{
				GuildID:       1001,
				State:         voice.StatePlaying,
				DAVEAvailable: true,
				DAVE: dave.Snapshot{
					ProtocolVersion: 1,
					ProtocolReady:   false,
					E2EEActive:      false,
					EpochID:         0,
					Degraded:        true,
					Stats: dave.Stats{
						CommitsProcessed:          1,
						CommitsFailed:             2,
						WelcomesJoined:            3,
						WelcomesFailed:            4,
						WelcomePanics:             0,
						ProposalsRejected:         5,
						RecoveryAttempts:          6,
						RecoveryAttemptsTransport: 2,
						RejectedReplayFrames:      7,
						PassthroughFrames:         8,
						DegradedDuration:          150 * time.Millisecond,
						TransportRetryDuration:    250 * time.Millisecond,
					},
				},
			},
		},
	}

	var out bytes.Buffer
	con, err := NewConsole(strings.NewReader("dave A wait\n"), &out, ctrl, Options{
		Presets:        testPresets(),
		CommandTimeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewConsole: %v", err)
	}
	if err := con.Run(context.Background()); err != nil {
		t.Fatalf("Run = %v, want nil on EOF", err)
	}

	outStr := out.String()
	for _, want := range []string{
		"dave guild=1001",
		"available=true",
		"v=1",
		"proto_ready=false",
		"e2ee=false",
		"epoch=0",
		"degraded=true",
		"degraded_dur=150ms",
		"commits=1/2",
		"welcomes=3/4",
		"panics=0",
		"proposals_rejected=5",
		"recovery=6",
		"recovery_transport=2",
		"transport_retry_dur=250ms",
		"replay_rejected=7",
		"passthrough=8",
		"epoch_code=none(no_active_epoch)",
	} {
		if !strings.Contains(outStr, want) {
			t.Fatalf("expected diagnostic field %q in output:\n%s", want, outStr)
		}
	}

	diagIdx := strings.Index(outStr, "dave guild=1001")
	errIdx := strings.Index(outStr, "error: wait DAVE ready: context deadline exceeded")
	if diagIdx < 0 || errIdx < 0 || errIdx <= diagIdx {
		t.Fatalf("expected diagnostic line before wait timeout error line, got:\n%s", outStr)
	}
}
