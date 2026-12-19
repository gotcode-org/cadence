//go:build live

package discord

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/audio"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/voice"
)

const (
	liveOpenTimeout     = 15 * time.Second
	liveReadyTimeout    = 15 * time.Second
	liveJoinTimeout     = 20 * time.Second
	liveDAVEReadyWait   = 15 * time.Second
	liveLeaveTimeout    = 10 * time.Second
	liveShutdownTimeout = 10 * time.Second
	livePollInterval    = 50 * time.Millisecond
)

type liveEnv struct {
	Token   config.Secret
	GuildA  snowflake.ID
	ChanA1  snowflake.ID
	ChanA2  snowflake.ID
	GuildB  snowflake.ID
	ChanB1  snowflake.ID
	PlayDur time.Duration
	Cycles  int
}

type liveLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *liveLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *liveLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func loadLiveEnv(t *testing.T, requireMultiGuild bool) liveEnv {
	t.Helper()

	if os.Getenv("POC_RUN_LIVE") != "1" {
		t.Skip("skipping live Discord validation test: set POC_RUN_LIVE=1 with DISCORD_TOKEN, POC_GUILD_A_ID, and POC_CHANNEL_A1_ID to run")
	}

	rawToken := strings.TrimSpace(os.Getenv("DISCORD_TOKEN"))
	if rawToken == "" {
		t.Skip("skipping live Discord validation test: DISCORD_TOKEN environment variable is required")
	}

	guildAStr := strings.TrimSpace(os.Getenv("POC_GUILD_A_ID"))
	chanA1Str := strings.TrimSpace(os.Getenv("POC_CHANNEL_A1_ID"))
	if guildAStr == "" || chanA1Str == "" {
		t.Skip("skipping live Discord validation test: POC_GUILD_A_ID and POC_CHANNEL_A1_ID are required")
	}

	guildA := parseLiveSnowflake(t, "POC_GUILD_A_ID", guildAStr)
	chanA1 := parseLiveSnowflake(t, "POC_CHANNEL_A1_ID", chanA1Str)

	var chanA2 snowflake.ID
	if v := strings.TrimSpace(os.Getenv("POC_CHANNEL_A2_ID")); v != "" {
		chanA2 = parseLiveSnowflake(t, "POC_CHANNEL_A2_ID", v)
	}

	var guildB, chanB1 snowflake.ID
	guildBStr := strings.TrimSpace(os.Getenv("POC_GUILD_B_ID"))
	chanB1Str := strings.TrimSpace(os.Getenv("POC_CHANNEL_B1_ID"))
	if requireMultiGuild && (guildBStr == "" || chanB1Str == "") {
		t.Skip("skipping optional L14 multi-guild live test: set POC_GUILD_B_ID and POC_CHANNEL_B1_ID to enable")
	}
	if guildBStr != "" {
		guildB = parseLiveSnowflake(t, "POC_GUILD_B_ID", guildBStr)
	}
	if chanB1Str != "" {
		chanB1 = parseLiveSnowflake(t, "POC_CHANNEL_B1_ID", chanB1Str)
	}

	playDur := 10 * time.Second
	if v := strings.TrimSpace(os.Getenv("POC_LIVE_PLAY_DURATION")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			t.Fatalf("invalid POC_LIVE_PLAY_DURATION %q", v)
		}
		playDur = d
	}

	cycles := 3
	if v := strings.TrimSpace(os.Getenv("POC_LIVE_CYCLES")); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			t.Fatalf("invalid POC_LIVE_CYCLES %q", v)
		}
		cycles = n
	}

	return liveEnv{
		Token:   config.Secret(rawToken),
		GuildA:  guildA,
		ChanA1:  chanA1,
		ChanA2:  chanA2,
		GuildB:  guildB,
		ChanB1:  chanB1,
		PlayDur: playDur,
		Cycles:  cycles,
	}
}

func parseLiveSnowflake(t *testing.T, name, raw string) snowflake.ID {
	t.Helper()
	id, err := snowflake.Parse(raw)
	if err != nil || id == 0 {
		t.Fatalf("invalid %s snowflake %q: %v", name, raw, err)
	}
	return id
}

func newLiveClientAndConnect(t *testing.T, env liveEnv, mgrOpts voice.ManagerOptions) (*Client, *liveLogBuffer) {
	t.Helper()

	var logBuf liveLogBuffer
	logger := observe.NewLogger(&logBuf, slog.LevelInfo, observe.WithSecretValues(env.Token.Value()))

	if mgrOpts.Session.CloseTimeout == 0 {
		mgrOpts.Session.CloseTimeout = 5 * time.Second
	}
	if mgrOpts.Session.Tone.FrequencyHz == 0 {
		mgrOpts.Session.Tone.FrequencyHz = audio.DefaultFrequencyHz
	}
	if mgrOpts.Session.Tone.BitrateBps == 0 {
		mgrOpts.Session.Tone.BitrateBps = audio.DefaultBitrateBps
	}

	client, err := NewClient(ClientOptions{
		Token:   env.Token,
		Logger:  logger,
		Manager: mgrOpts,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	t.Cleanup(func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), liveShutdownTimeout)
		defer cancel()
		if err := client.Shutdown(shutCtx); err != nil {
			t.Errorf("cleanup client.Shutdown error: %v", err)
		}
		if got := client.DAVEFactory().TrackedCount(); got != 0 {
			t.Errorf("cleanup TrackedCount = %d, want 0", got)
		}
		if logs := logBuf.String(); strings.Contains(logs, env.Token.Value()) {
			t.Errorf("bot token leaked in live logs")
		}
		if logs := logBuf.String(); logs != "" {
			t.Logf("live logs:\n%s", logs)
		}
	})

	openCtx, cancelOpen := context.WithTimeout(context.Background(), liveOpenTimeout)
	defer cancelOpen()
	if err := client.Open(openCtx); err != nil {
		t.Fatalf("client.Open: %v", err)
	}

	readyCtx, cancelReady := context.WithTimeout(context.Background(), liveReadyTimeout)
	defer cancelReady()
	if err := client.WaitReady(readyCtx); err != nil {
		t.Fatalf("client.WaitReady: %v", err)
	}
	if !client.IsReady() {
		t.Fatalf("expected IsReady() == true after WaitReady")
	}
	if client.BotUserID() == 0 {
		t.Fatalf("expected non-zero BotUserID after Ready")
	}
	return client, &logBuf
}

func joinAndWaitDAVE(t *testing.T, client *Client, guildID, channelID snowflake.ID) voice.SessionSnapshot {
	t.Helper()

	joinCtx, cancelJoin := context.WithTimeout(context.Background(), liveJoinTimeout)
	defer cancelJoin()
	if err := client.Join(joinCtx, guildID, channelID); err != nil {
		t.Fatalf("client.Join(guild=%s, chan=%s): %v", guildID, channelID, err)
	}

	daveCtx, cancelDAVE := context.WithTimeout(context.Background(), liveDAVEReadyWait)
	defer cancelDAVE()
	waitDur, err := client.Sessions().WaitDAVEReady(daveCtx, guildID)
	if err != nil {
		t.Fatalf("WaitDAVEReady(guild=%s): %v", guildID, err)
	}
	t.Logf("guild %s DAVE ready in %s", guildID, waitDur)

	sess, ok := client.Sessions().Get(guildID)
	if !ok {
		t.Fatalf("session missing for guild %s after Join", guildID)
	}
	snap := sess.Snapshot()
	if !snap.DAVEAvailable || !snap.DAVE.ProtocolReady || !snap.DAVE.E2EEActive || snap.DAVE.ProtocolVersion < 1 {
		t.Fatalf("expected active DAVE v1 E2EE snapshot, got %+v", snap.DAVE)
	}
	if snap.DAVE.Stats.DowngradeToV0 != 0 {
		t.Fatalf("unexpected DowngradeToV0=%d", snap.DAVE.Stats.DowngradeToV0)
	}
	return snap
}

func waitLiveCondition(t *testing.T, timeout time.Duration, label string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, label)
		}
		time.Sleep(livePollInterval)
	}
}

// TestLiveL1_GatewayAuthAndReady covers Stage 5C live test L1.
func TestLiveL1_GatewayAuthAndReady(t *testing.T) {
	env := loadLiveEnv(t, false)
	client, _ := newLiveClientAndConnect(t, env, voice.ManagerOptions{})

	shutCtx, cancel := context.WithTimeout(context.Background(), liveShutdownTimeout)
	defer cancel()
	if err := client.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// TestLiveL2toL5_VoiceJoinDAVEE2EEAndEpoch covers Stage 5C live tests L2, L3, L4, and L5.
func TestLiveL2toL5_VoiceJoinDAVEE2EEAndEpoch(t *testing.T) {
	env := loadLiveEnv(t, false)
	client, _ := newLiveClientAndConnect(t, env, voice.ManagerOptions{})

	snap := joinAndWaitDAVE(t, client, env.GuildA, env.ChanA1)
	if snap.State != voice.StatePlaying || snap.ChannelID != env.ChanA1 {
		t.Fatalf("unexpected post-join snapshot: state=%s chan=%s", snap.State, snap.ChannelID)
	}

	codeCtx, cancelCode := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelCode()
	code, err := client.Sessions().EpochCode(codeCtx, env.GuildA)
	if err != nil || code == "" {
		t.Fatalf("EpochCode = (%q, %v), want non-empty verification code", code, err)
	}
	t.Logf("guild %s DAVE epoch=%d verification_code=%q", env.GuildA, snap.DAVE.EpochID, code)

	sess, _ := client.Sessions().Get(env.GuildA)
	waitLiveCondition(t, 3*time.Second, "outbound encrypted Opus frames", func() bool {
		return sess.Stats().FramesSent >= 25
	})

	after := sess.Snapshot()
	if after.DAVE.Stats.EncryptFailures != 0 || after.DAVE.Stats.CommitsFailed != 0 || after.DAVE.Stats.WelcomesFailed != 0 || after.DAVE.Stats.WelcomePanics != 0 {
		t.Fatalf("unexpected DAVE failures: %+v", after.DAVE.Stats)
	}
	if after.Stats.WriteErrors != 0 || after.Stats.EncodeErrors != 0 {
		t.Fatalf("unexpected sender errors: %+v", after.Stats)
	}

	leaveCtx, cancelLeave := context.WithTimeout(context.Background(), liveLeaveTimeout)
	defer cancelLeave()
	if err := client.Sessions().Leave(leaveCtx, env.GuildA); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	if conn := client.VoiceManager().GetConn(env.GuildA); conn != nil {
		t.Fatalf("expected VoiceManager.GetConn == nil after Leave")
	}
}

// TestLiveL8_ShortContinuousPlaybackPacing covers Stage 5C live test L8 (short form).
func TestLiveL8_ShortContinuousPlaybackPacing(t *testing.T) {
	env := loadLiveEnv(t, false)
	client, _ := newLiveClientAndConnect(t, env, voice.ManagerOptions{
		Session: voice.SessionOptions{
			Tone: audio.ToneOptions{
				FrequencyHz:  440,
				BeepInterval: time.Second,
			},
		},
	})

	joinAndWaitDAVE(t, client, env.GuildA, env.ChanA1)
	sess, _ := client.Sessions().Get(env.GuildA)
	waitLiveCondition(t, 3*time.Second, "initial frame flow", func() bool {
		return sess.Stats().FramesSent > 0
	})

	startFrames := sess.Stats().FramesSent
	time.Sleep(env.PlayDur)
	endSnap := sess.Snapshot()
	deltaFrames := endSnap.Stats.FramesSent - startFrames
	expectedFrames := uint64(env.PlayDur / audio.FrameDuration)

	t.Logf("L8 pacing dur=%s delta_frames=%d expected≈%d resync=%d p99=%s max=%s",
		env.PlayDur, deltaFrames, expectedFrames, endSnap.Stats.ResyncCount, endSnap.Stats.LatenessP99, endSnap.Stats.LatenessMax)

	if deltaFrames < expectedFrames*85/100 {
		t.Fatalf("insufficient frame delivery: got %d frames over %s (expected ~%d)", deltaFrames, env.PlayDur, expectedFrames)
	}
	if endSnap.Stats.WriteErrors != 0 || endSnap.Stats.EncodeErrors != 0 {
		t.Fatalf("unexpected sender errors during continuous playback: %+v", endSnap.Stats)
	}
	rtSnap := observe.CollectRuntimeSnapshot(false, client.Sessions().SenderStats())
	t.Logf("L8 runtime: goroutines=%d heap_alloc=%d fds=%d/%t", rtSnap.Goroutines, rtSnap.HeapAllocBytes, rtSnap.OpenFDs, rtSnap.FDSupported)
}

// TestLiveL9_PauseAndResume covers Stage 5C live test L9.
func TestLiveL9_PauseAndResume(t *testing.T) {
	env := loadLiveEnv(t, false)
	client, _ := newLiveClientAndConnect(t, env, voice.ManagerOptions{})

	joinAndWaitDAVE(t, client, env.GuildA, env.ChanA1)
	sess, _ := client.Sessions().Get(env.GuildA)
	waitLiveCondition(t, 3*time.Second, "initial playback frames", func() bool {
		return sess.Stats().FramesSent >= 10
	})

	if err := client.Sessions().Pause(env.GuildA); err != nil {
		t.Fatalf("Pause: %v", err)
	}
	waitLiveCondition(t, 2*time.Second, "5 silence frames on pause", func() bool {
		return sess.Stats().SilenceFramesSent >= voice.DefaultSilenceTrailFrames
	})

	pausedFrames := sess.Stats().FramesSent
	time.Sleep(300 * time.Millisecond)
	if afterSleep := sess.Stats(); afterSleep.FramesSent != pausedFrames || sess.State() != voice.StatePaused {
		t.Fatalf("expected frozen FramesSent (%d vs %d) and StatePaused (got %s)", afterSleep.FramesSent, pausedFrames, sess.State())
	}

	if err := client.Sessions().Resume(env.GuildA); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	waitLiveCondition(t, 3*time.Second, "resumed playback frames", func() bool {
		return sess.Stats().FramesSent >= pausedFrames+15 && sess.State() == voice.StatePlaying
	})
}

// TestLiveL10_FiniteSourceEOFAndCleanup covers Stage 5C live test L10.
func TestLiveL10_FiniteSourceEOFAndCleanup(t *testing.T) {
	env := loadLiveEnv(t, false)
	const (
		finiteFrames           = 75 // 1.5s at 50 fps
		eofQuietWindow         = 300 * time.Millisecond
		leaveEchoDrainTimeout  = 1500 * time.Millisecond
		runtimeBaselineTimeout = 2 * time.Second
		goroutineSlack         = 4
		fdSlack                = 2
	)

	client, logBuf := newLiveClientAndConnect(t, env, voice.ManagerOptions{
		Session: voice.SessionOptions{
			Tone: audio.ToneOptions{
				FrequencyHz: 440,
				MaxFrames:   finiteFrames,
			},
		},
	})

	baseRT := observe.CollectRuntimeSnapshot(true, nil)
	t.Logf("L10 baseline runtime: goroutines=%d open_fds=%d fd_supported=%t heap_alloc=%d",
		baseRT.Goroutines, baseRT.OpenFDs, baseRT.FDSupported, baseRT.HeapAllocBytes)

	// Cycle 1: join, play finite source to EOF, verify retention/DAVE/quiet stability, then leave.
	joinAndWaitDAVE(t, client, env.GuildA, env.ChanA1)
	sess, ok := client.Sessions().Get(env.GuildA)
	if !ok {
		t.Fatalf("cycle 1 session missing for guild %s", env.GuildA)
	}
	conn1 := client.VoiceManager().GetConn(env.GuildA)
	if conn1 == nil {
		t.Fatalf("cycle 1 VoiceManager.GetConn returned nil")
	}
	dave1 := conn1.DAVE()
	if dave1 == nil {
		t.Fatalf("cycle 1 VoiceConn.DAVE() returned nil")
	}

	waitLiveCondition(t, 3*time.Second, "cycle 1 active playback frames", func() bool {
		return sess.Stats().FramesSent > 0
	})
	active1RT := observe.CollectRuntimeSnapshot(false, nil)
	t.Logf("L10 cycle 1 active runtime: goroutines=%d open_fds=%d fd_supported=%t frames=%d",
		active1RT.Goroutines, active1RT.OpenFDs, active1RT.FDSupported, sess.Stats().FramesSent)

	assertCycleEOFState(t, "cycle 1", client, sess, env.GuildA, env.ChanA1, conn1, 0, 0, finiteFrames, eofQuietWindow)

	prevDisconnectLogs := strings.Count(logBuf.String(), "discord bot voice disconnected externally")
	assertLeaveCleanup(t, "cycle 1", client, sess, env.GuildA)

	// Between cycles: drain delayed Leave disconnect echo before starting Cycle 2.
	waitLeaveDisconnectEcho(t, logBuf, prevDisconnectLogs, leaveEchoDrainTimeout)
	waitRuntimeNearBaseline(t, "after cycle 1 leave", baseRT, runtimeBaselineTimeout, goroutineSlack, fdSlack)

	// Cycle 2: rejoin same guild/channel, verify fresh conn/DAVE/source, second EOF, and cleanup.
	baseFrames2 := sess.Stats().FramesSent
	baseSilence2 := sess.Stats().SilenceFramesSent

	joinAndWaitDAVE(t, client, env.GuildA, env.ChanA1)
	conn2 := client.VoiceManager().GetConn(env.GuildA)
	if conn2 == nil {
		t.Fatalf("cycle 2 VoiceManager.GetConn returned nil")
	}
	if conn2 == conn1 {
		t.Fatalf("cycle 2 reused cycle 1 VoiceConn pointer %p; expected fresh connection", conn2)
	}
	dave2 := conn2.DAVE()
	if dave2 == nil {
		t.Fatalf("cycle 2 VoiceConn.DAVE() returned nil")
	}
	if dave2 == dave1 {
		t.Fatalf("cycle 2 reused cycle 1 DAVE session pointer %p; expected fresh session", dave2)
	}
	if tracked := client.DAVEFactory().TrackedCount(); tracked != 1 {
		t.Fatalf("cycle 2 DAVEFactory.TrackedCount() = %d, want 1", tracked)
	}

	waitLiveCondition(t, 3*time.Second, "cycle 2 fresh audio frames", func() bool {
		return sess.Stats().FramesSent > baseFrames2
	})
	active2RT := observe.CollectRuntimeSnapshot(false, nil)
	t.Logf("L10 cycle 2 active runtime: goroutines=%d open_fds=%d fd_supported=%t frames_delta=%d",
		active2RT.Goroutines, active2RT.OpenFDs, active2RT.FDSupported, sess.Stats().FramesSent-baseFrames2)

	assertCycleEOFState(t, "cycle 2", client, sess, env.GuildA, env.ChanA1, conn2, baseFrames2, baseSilence2, finiteFrames, eofQuietWindow)
	assertLeaveCleanup(t, "cycle 2", client, sess, env.GuildA)
	waitRuntimeNearBaseline(t, "after cycle 2 leave", baseRT, runtimeBaselineTimeout, goroutineSlack, fdSlack)
}

func isValidEpochCode(code string) bool {
	digits := 0
	for _, r := range strings.TrimSpace(code) {
		switch {
		case r >= '0' && r <= '9':
			digits++
		case r == ' ' || r == '\t' || r == '-':
		default:
			return false
		}
	}
	return digits == 30
}

func assertCycleEOFState(
	t *testing.T,
	label string,
	client *Client,
	sess *voice.GuildSession,
	guildID, channelID snowflake.ID,
	expectedConn disgovoice.Conn,
	baseFrames, baseSilence, expectedFrames uint64,
	quietWindow time.Duration,
) {
	t.Helper()

	waitLiveCondition(t, 8*time.Second, label+" finite source EOF transition to paused", func() bool {
		snap := sess.Snapshot()
		return snap.SourceEOF && snap.State == voice.StatePaused && snap.Stats.SilenceFramesSent >= baseSilence+voice.DefaultSilenceTrailFrames
	})

	snap := sess.Snapshot()
	if snap.State != voice.StatePaused || !snap.SourceEOF {
		t.Fatalf("%s post-EOF state=%s sourceEOF=%t, want paused/true", label, snap.State, snap.SourceEOF)
	}
	if snap.LastErr != nil {
		t.Fatalf("%s expected nil LastErr on clean EOF, got %v", label, snap.LastErr)
	}
	if deltaFrames := snap.Stats.FramesSent - baseFrames; deltaFrames != expectedFrames {
		t.Fatalf("%s FramesSent delta = %d (total=%d base=%d), want %d",
			label, deltaFrames, snap.Stats.FramesSent, baseFrames, expectedFrames)
	}
	if deltaSilence := snap.Stats.SilenceFramesSent - baseSilence; deltaSilence != voice.DefaultSilenceTrailFrames {
		t.Fatalf("%s SilenceFramesSent delta = %d (total=%d base=%d), want %d",
			label, deltaSilence, snap.Stats.SilenceFramesSent, baseSilence, voice.DefaultSilenceTrailFrames)
	}
	if snap.Stats.WriteErrors != 0 || snap.Stats.EncodeErrors != 0 {
		t.Fatalf("%s unexpected sender errors on EOF: %+v", label, snap.Stats)
	}

	if snap.ChannelID != channelID {
		t.Fatalf("%s post-EOF ChannelID = %s, want retained %s", label, snap.ChannelID, channelID)
	}
	gotConn := client.VoiceManager().GetConn(guildID)
	if gotConn == nil {
		t.Fatalf("%s VoiceManager.GetConn returned nil after EOF; expected retained connection", label)
	}
	if gotConn != expectedConn {
		t.Fatalf("%s VoiceManager.GetConn = %p, want %p", label, gotConn, expectedConn)
	}
	if ch := gotConn.ChannelID(); ch == nil || *ch != channelID {
		t.Fatalf("%s VoiceConn.ChannelID() = %v, want %s", label, ch, channelID)
	}
	if tracked := client.DAVEFactory().TrackedCount(); tracked != 1 {
		t.Fatalf("%s post-EOF DAVEFactory.TrackedCount() = %d, want 1", label, tracked)
	}

	// Intentionally avoid asserting WelcomesFailed == 0 / RecoveryAttempts == 0 / DegradedDuration == 0
	// because dave-go v0.6.0 can experience and auto-recover from a redundant Op 30 Welcome collision.
	if !snap.DAVEAvailable || snap.DAVE.ProtocolVersion < 1 || !snap.DAVE.ProtocolReady || !snap.DAVE.E2EEActive || snap.DAVE.Degraded {
		t.Fatalf("%s unhealthy post-EOF DAVE state: avail=%t %+v", label, snap.DAVEAvailable, snap.DAVE)
	}
	if snap.DAVE.Stats.DowngradeToV0 != 0 || snap.DAVE.Stats.EncryptFailures != 0 || snap.DAVE.Stats.WelcomePanics != 0 {
		t.Fatalf("%s unexpected post-EOF DAVE failures: %+v", label, snap.DAVE.Stats)
	}

	codeCtx, cancelCode := context.WithTimeout(context.Background(), 5*time.Second)
	code, codeErr := client.Sessions().EpochCode(codeCtx, guildID)
	cancelCode()
	if codeErr != nil || !isValidEpochCode(code) {
		t.Fatalf("%s post-EOF EpochCode = (%q, %v), want valid 30-digit code", label, code, codeErr)
	}
	t.Logf("L10 %s post-EOF DAVE: v=%d epoch=%d welcomes=%d/%d recovery=%d code=%q",
		label, snap.DAVE.ProtocolVersion, snap.DAVE.EpochID,
		snap.DAVE.Stats.WelcomesJoined, snap.DAVE.Stats.WelcomesFailed, snap.DAVE.Stats.RecoveryAttempts, code)

	if err := client.Sessions().Resume(guildID); !errors.Is(err, voice.ErrSourceExhausted) {
		t.Fatalf("%s Resume after EOF = %v, want ErrSourceExhausted", label, err)
	}
	if err := client.Sessions().Skip(guildID, 550); !errors.Is(err, voice.ErrSourceExhausted) {
		t.Fatalf("%s Skip after EOF = %v, want ErrSourceExhausted", label, err)
	}

	time.Sleep(quietWindow)
	afterQuiet := sess.Snapshot()
	if afterQuiet.State != voice.StatePaused || !afterQuiet.SourceEOF {
		t.Fatalf("%s after %s quiet window: state=%s sourceEOF=%t, want paused/true",
			label, quietWindow, afterQuiet.State, afterQuiet.SourceEOF)
	}
	if afterQuiet.Stats.FramesSent != snap.Stats.FramesSent || afterQuiet.Stats.SilenceFramesSent != snap.Stats.SilenceFramesSent {
		t.Fatalf("%s counters changed during %s quiet window: frames %d->%d silence %d->%d",
			label, quietWindow, snap.Stats.FramesSent, afterQuiet.Stats.FramesSent,
			snap.Stats.SilenceFramesSent, afterQuiet.Stats.SilenceFramesSent)
	}
	if afterQuiet.Stats.WriteErrors != 0 || afterQuiet.Stats.EncodeErrors != 0 {
		t.Fatalf("%s unexpected sender errors after quiet window: %+v", label, afterQuiet.Stats)
	}
	if afterQuiet.ChannelID != channelID {
		t.Fatalf("%s after quiet window ChannelID = %s, want %s", label, afterQuiet.ChannelID, channelID)
	}
	if got := client.VoiceManager().GetConn(guildID); got != expectedConn {
		t.Fatalf("%s after quiet window VoiceManager.GetConn = %p, want %p", label, got, expectedConn)
	}
	if tracked := client.DAVEFactory().TrackedCount(); tracked != 1 {
		t.Fatalf("%s after quiet window DAVEFactory.TrackedCount() = %d, want 1", label, tracked)
	}

	postEOFRT := observe.CollectRuntimeSnapshot(true, nil)
	t.Logf("L10 %s post-EOF runtime: goroutines=%d open_fds=%d fd_supported=%t heap_alloc=%d",
		label, postEOFRT.Goroutines, postEOFRT.OpenFDs, postEOFRT.FDSupported, postEOFRT.HeapAllocBytes)
}

func assertLeaveCleanup(t *testing.T, label string, client *Client, sess *voice.GuildSession, guildID snowflake.ID) {
	t.Helper()

	leaveCtx, cancelLeave := context.WithTimeout(context.Background(), liveLeaveTimeout)
	err := client.Sessions().Leave(leaveCtx, guildID)
	cancelLeave()
	if err != nil {
		t.Fatalf("%s Leave after EOF: %v", label, err)
	}

	snap := sess.Snapshot()
	if snap.State != voice.StateIdle || snap.SourceEOF || snap.ChannelID != 0 {
		t.Fatalf("%s post-Leave snapshot = (state=%s sourceEOF=%t chan=%s), want idle/false/0",
			label, snap.State, snap.SourceEOF, snap.ChannelID)
	}
	if conn := client.VoiceManager().GetConn(guildID); conn != nil {
		t.Fatalf("%s expected VoiceManager.GetConn == nil after Leave, got %p", label, conn)
	}
	if tracked := client.DAVEFactory().TrackedCount(); tracked != 0 {
		t.Fatalf("%s expected DAVEFactory.TrackedCount() == 0 after Leave, got %d", label, tracked)
	}
}

func waitLeaveDisconnectEcho(t *testing.T, logBuf *liveLogBuffer, prevCount int, timeout time.Duration) {
	t.Helper()

	start := time.Now()
	deadline := start.Add(timeout)
	for {
		if got := strings.Count(logBuf.String(), "discord bot voice disconnected externally"); got > prevCount {
			t.Logf("L10 leave disconnect echo observed in %s (count %d->%d)", time.Since(start), prevCount, got)
			return
		}
		if !time.Now().Before(deadline) {
			t.Logf("L10 leave disconnect echo not observed within full %s drain window (count remained %d); proceeding with Cycle 2",
				timeout, prevCount)
			return
		}
		time.Sleep(livePollInterval)
	}
}

func waitRuntimeNearBaseline(t *testing.T, label string, base observe.RuntimeSnapshot, timeout time.Duration, goroutineSlack, fdSlack int) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var last observe.RuntimeSnapshot
	for {
		last = observe.CollectRuntimeSnapshot(true, nil)
		goroutinesOK := last.Goroutines <= base.Goroutines+goroutineSlack
		fdsOK := !base.FDSupported || !last.FDSupported || last.OpenFDs <= base.OpenFDs+fdSlack
		if goroutinesOK && fdsOK {
			t.Logf("L10 runtime %s: goroutines=%d (base=%d) open_fds=%d (base=%d fd_supported=%t) heap_alloc=%d",
				label, last.Goroutines, base.Goroutines, last.OpenFDs, base.OpenFDs, last.FDSupported, last.HeapAllocBytes)
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("L10 runtime %s did not return near baseline within %s: goroutines=%d (base=%d slack=+%d) open_fds=%d (base=%d slack=+%d fd_supported=%t/%t)",
				label, timeout, last.Goroutines, base.Goroutines, goroutineSlack,
				last.OpenFDs, base.OpenFDs, fdSlack, base.FDSupported, last.FDSupported)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestLiveL12_GracefulShutdownWhilePlaying covers Stage 5C live test L12.
func TestLiveL12_GracefulShutdownWhilePlaying(t *testing.T) {
	env := loadLiveEnv(t, false)
	const (
		minInitialFrames        = 25
		minAdvanceFrames        = 5
		postShutdownQuietWindow = 300 * time.Millisecond
		runtimeBaselineTimeout  = 2 * time.Second
		goroutineSlack          = 4
		fdSlack                 = 2
	)

	client, logBuf := newLiveClientAndConnect(t, env, voice.ManagerOptions{})

	baseRT := observe.CollectRuntimeSnapshot(true, nil)
	t.Logf("L12 baseline runtime: goroutines=%d open_fds=%d fd_supported=%t heap_alloc=%d",
		baseRT.Goroutines, baseRT.OpenFDs, baseRT.FDSupported, baseRT.HeapAllocBytes)

	joinAndWaitDAVE(t, client, env.GuildA, env.ChanA1)
	sess, ok := client.Sessions().Get(env.GuildA)
	if !ok {
		t.Fatalf("session missing for guild %s after Join", env.GuildA)
	}

	waitLiveCondition(t, 3*time.Second, "initial active playback frames before shutdown", func() bool {
		return sess.Stats().FramesSent >= minInitialFrames
	})
	sampleFrames := sess.Stats().FramesSent
	waitLiveCondition(t, 1*time.Second, "advancing playback frames before shutdown", func() bool {
		return sess.Stats().FramesSent >= sampleFrames+minAdvanceFrames
	})

	preSnap := sess.Snapshot()
	if preSnap.State != voice.StatePlaying || preSnap.SourceEOF {
		t.Fatalf("pre-shutdown state=%s sourceEOF=%t, want playing/false", preSnap.State, preSnap.SourceEOF)
	}
	if preSnap.ChannelID != env.ChanA1 {
		t.Fatalf("pre-shutdown ChannelID = %s, want %s", preSnap.ChannelID, env.ChanA1)
	}
	if preSnap.LastErr != nil {
		t.Fatalf("pre-shutdown LastErr = %v, want nil", preSnap.LastErr)
	}
	if preSnap.Stats.WriteErrors != 0 || preSnap.Stats.EncodeErrors != 0 {
		t.Fatalf("unexpected pre-shutdown sender errors: %+v", preSnap.Stats)
	}
	conn := client.VoiceManager().GetConn(env.GuildA)
	if conn == nil {
		t.Fatalf("expected non-nil VoiceConn before Shutdown")
	}
	if ch := conn.ChannelID(); ch == nil || *ch != env.ChanA1 {
		t.Fatalf("pre-shutdown VoiceConn.ChannelID() = %v, want %s", ch, env.ChanA1)
	}
	if tracked := client.DAVEFactory().TrackedCount(); tracked != 1 {
		t.Fatalf("pre-shutdown DAVEFactory.TrackedCount() = %d, want 1", tracked)
	}

	// Intentionally avoid failing on recovered Welcome collisions (WelcomesFailed/RecoveryAttempts/DegradedDuration).
	if !preSnap.DAVEAvailable || preSnap.DAVE.ProtocolVersion < 1 || !preSnap.DAVE.ProtocolReady || !preSnap.DAVE.E2EEActive || preSnap.DAVE.Degraded {
		t.Fatalf("unhealthy pre-shutdown DAVE state: avail=%t %+v", preSnap.DAVEAvailable, preSnap.DAVE)
	}
	if preSnap.DAVE.Stats.DowngradeToV0 != 0 || preSnap.DAVE.Stats.EncryptFailures != 0 || preSnap.DAVE.Stats.WelcomePanics != 0 {
		t.Fatalf("unexpected pre-shutdown DAVE failures: %+v", preSnap.DAVE.Stats)
	}

	codeCtx, cancelCode := context.WithTimeout(context.Background(), 5*time.Second)
	code, codeErr := client.Sessions().EpochCode(codeCtx, env.GuildA)
	cancelCode()
	if codeErr != nil || !isValidEpochCode(code) {
		t.Fatalf("pre-shutdown EpochCode = (%q, %v), want valid 30-digit code", code, codeErr)
	}
	t.Logf("L12 pre-shutdown DAVE: v=%d epoch=%d welcomes=%d/%d recovery=%d code=%q",
		preSnap.DAVE.ProtocolVersion, preSnap.DAVE.EpochID,
		preSnap.DAVE.Stats.WelcomesJoined, preSnap.DAVE.Stats.WelcomesFailed, preSnap.DAVE.Stats.RecoveryAttempts, code)

	activeRT := observe.CollectRuntimeSnapshot(false, nil)
	t.Logf("L12 active runtime before shutdown: goroutines=%d open_fds=%d fd_supported=%t frames=%d",
		activeRT.Goroutines, activeRT.OpenFDs, activeRT.FDSupported, preSnap.Stats.FramesSent)

	// Invoke Shutdown directly while playback is actively running (no prior Pause or Leave).
	shutCtx, cancelShut := context.WithTimeout(context.Background(), liveShutdownTimeout)
	shutStart := time.Now()
	shutErr := client.Shutdown(shutCtx)
	shutElapsed := time.Since(shutStart)
	shutCtxErr := shutCtx.Err()
	cancelShut()
	t.Logf("L12 shutdown duration=%s deadline=%s", shutElapsed, liveShutdownTimeout)
	if shutErr != nil {
		t.Fatalf("Shutdown while playing: %v", shutErr)
	}
	if shutCtxErr != nil {
		t.Fatalf("Shutdown context error = %v, want nil", shutCtxErr)
	}
	if shutElapsed >= liveShutdownTimeout {
		t.Fatalf("Shutdown elapsed %s met or exceeded deadline %s", shutElapsed, liveShutdownTimeout)
	}

	if got := client.DAVEFactory().TrackedCount(); got != 0 {
		t.Fatalf("TrackedCount after Shutdown = %d, want 0", got)
	}
	if conn := client.VoiceManager().GetConn(env.GuildA); conn != nil {
		t.Fatalf("expected VoiceManager.GetConn == nil after Shutdown, got %p", conn)
	}
	if statuses := client.Sessions().Status(); len(statuses) != 0 {
		t.Fatalf("expected empty SessionManager.Status() after Shutdown, got %d sessions: %+v", len(statuses), statuses)
	}
	if _, ok := client.Sessions().Get(env.GuildA); ok {
		t.Fatalf("expected SessionManager.Get(%s) == false after Shutdown", env.GuildA)
	}
	if state := sess.State(); state != voice.StateClosed {
		t.Fatalf("retained session state after Shutdown = %s, want closed", state)
	}
	postSnap := sess.Snapshot()
	if postSnap.State != voice.StateClosed || postSnap.ChannelID != 0 {
		t.Fatalf("post-shutdown snapshot state=%s channel=%s, want closed/0", postSnap.State, postSnap.ChannelID)
	}
	if postSnap.Stats.FramesSent < preSnap.Stats.FramesSent {
		t.Fatalf("non-monotonic FramesSent across shutdown: pre=%d post=%d", preSnap.Stats.FramesSent, postSnap.Stats.FramesSent)
	}
	if postSnap.Stats.WriteErrors != 0 || postSnap.Stats.EncodeErrors != 0 {
		t.Fatalf("unexpected post-shutdown sender errors: %+v", postSnap.Stats)
	}
	if client.IsReady() {
		t.Fatalf("expected client.IsReady() == false after Shutdown")
	}
	if err := client.Join(context.Background(), env.GuildA, env.ChanA1); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("post-Shutdown Join = %v, want ErrClientClosed", err)
	}
	if err := client.Open(context.Background()); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("post-Shutdown Open = %v, want ErrClientClosed", err)
	}
	if err := client.Sessions().Join(context.Background(), env.GuildA, env.ChanA1); !errors.Is(err, voice.ErrManagerClosed) {
		t.Fatalf("post-Shutdown Sessions().Join = %v, want ErrManagerClosed", err)
	}

	repeatCtx, cancelRepeat := context.WithTimeout(context.Background(), 2*time.Second)
	repeatErr := client.Shutdown(repeatCtx)
	cancelRepeat()
	if repeatErr != nil {
		t.Fatalf("second Shutdown = %v, want nil", repeatErr)
	}

	// Verify sender quiescence (forced shutdown does not emit a 5-frame silence trail).
	finalFrames := postSnap.Stats.FramesSent
	finalSilence := postSnap.Stats.SilenceFramesSent
	time.Sleep(postShutdownQuietWindow)
	afterQuiet := sess.Stats()
	if afterQuiet.FramesSent != finalFrames || afterQuiet.SilenceFramesSent != finalSilence {
		t.Fatalf("sender stats changed during %s post-shutdown quiet window: frames %d->%d silence %d->%d",
			postShutdownQuietWindow, finalFrames, afterQuiet.FramesSent, finalSilence, afterQuiet.SilenceFramesSent)
	}

	postShutRT := observe.CollectRuntimeSnapshot(true, nil)
	t.Logf("L12 post-shutdown runtime: goroutines=%d open_fds=%d fd_supported=%t heap_alloc=%d",
		postShutRT.Goroutines, postShutRT.OpenFDs, postShutRT.FDSupported, postShutRT.HeapAllocBytes)
	waitRuntimeNearBaseline(t, "after shutdown while playing", baseRT, runtimeBaselineTimeout, goroutineSlack, fdSlack)

	if !strings.Contains(logBuf.String(), "discord client shutdown completed") {
		t.Fatalf("expected %q lifecycle log after Shutdown", "discord client shutdown completed")
	}
}

// TestLiveL13_RepeatedJoinMoveLeaveCycles covers Stage 5C live test L13.
func TestLiveL13_RepeatedJoinMoveLeaveCycles(t *testing.T) {
	env := loadLiveEnv(t, false)
	const (
		minCycleFrames         = 15
		leaveEchoDrainTimeout  = 1500 * time.Millisecond
		runtimeBaselineTimeout = 2 * time.Second
		goroutineSlack         = 4
		fdSlack                = 2
	)

	client, logBuf := newLiveClientAndConnect(t, env, voice.ManagerOptions{})

	baseRT := observe.CollectRuntimeSnapshot(true, nil)
	t.Logf("L13 baseline runtime: goroutines=%d open_fds=%d fd_supported=%t heap_alloc=%d",
		baseRT.Goroutines, baseRT.OpenFDs, baseRT.FDSupported, baseRT.HeapAllocBytes)

	assertActiveState := func(stage string, sess *voice.GuildSession, wantChan snowflake.ID, wantConn disgovoice.Conn) {
		t.Helper()

		snap := sess.Snapshot()
		if snap.State != voice.StatePlaying || snap.SourceEOF {
			t.Fatalf("%s state=%s sourceEOF=%t, want playing/false", stage, snap.State, snap.SourceEOF)
		}
		if snap.ChannelID != wantChan {
			t.Fatalf("%s ChannelID = %s, want %s", stage, snap.ChannelID, wantChan)
		}
		if snap.LastErr != nil {
			t.Fatalf("%s LastErr = %v, want nil", stage, snap.LastErr)
		}
		if snap.Stats.WriteErrors != 0 || snap.Stats.EncodeErrors != 0 {
			t.Fatalf("%s unexpected sender errors: %+v", stage, snap.Stats)
		}
		gotConn := client.VoiceManager().GetConn(env.GuildA)
		if gotConn == nil {
			t.Fatalf("%s VoiceManager.GetConn returned nil", stage)
		}
		if gotConn != wantConn {
			t.Fatalf("%s VoiceManager.GetConn = %p, want %p", stage, gotConn, wantConn)
		}
		if ch := gotConn.ChannelID(); ch == nil || *ch != wantChan {
			t.Fatalf("%s VoiceConn.ChannelID() = %v, want %s", stage, ch, wantChan)
		}
		if tracked := client.DAVEFactory().TrackedCount(); tracked != 1 {
			t.Fatalf("%s DAVEFactory.TrackedCount() = %d, want 1", stage, tracked)
		}
		// Log recovered Welcome collisions without masking genuine DAVE failures.
		if !snap.DAVEAvailable || snap.DAVE.ProtocolVersion < 1 || !snap.DAVE.ProtocolReady || !snap.DAVE.E2EEActive || snap.DAVE.Degraded {
			t.Fatalf("%s unhealthy DAVE state: avail=%t %+v", stage, snap.DAVEAvailable, snap.DAVE)
		}
		if snap.DAVE.Stats.DowngradeToV0 != 0 || snap.DAVE.Stats.EncryptFailures != 0 || snap.DAVE.Stats.WelcomePanics != 0 {
			t.Fatalf("%s unexpected DAVE failures: %+v", stage, snap.DAVE.Stats)
		}
		t.Logf("L13 %s: chan=%s frames=%d dave_v=%d epoch=%d welcomes=%d/%d recovery=%d",
			stage, wantChan, snap.Stats.FramesSent, snap.DAVE.ProtocolVersion, snap.DAVE.EpochID,
			snap.DAVE.Stats.WelcomesJoined, snap.DAVE.Stats.WelcomesFailed, snap.DAVE.Stats.RecoveryAttempts)
	}

	var (
		prevConn disgovoice.Conn
		prevDAVE any
	)
	for i := range env.Cycles {
		cycle := i + 1
		joinAndWaitDAVE(t, client, env.GuildA, env.ChanA1)
		sess, ok := client.Sessions().Get(env.GuildA)
		if !ok {
			t.Fatalf("cycle %d session missing for guild %s after Join", cycle, env.GuildA)
		}

		conn := client.VoiceManager().GetConn(env.GuildA)
		if conn == nil {
			t.Fatalf("cycle %d VoiceManager.GetConn returned nil after Join", cycle)
		}
		if prevConn != nil && conn == prevConn {
			t.Fatalf("cycle %d reused previous VoiceConn pointer %p; expected fresh connection", cycle, conn)
		}
		daveSess := conn.DAVE()
		if daveSess == nil {
			t.Fatalf("cycle %d VoiceConn.DAVE() returned nil after Join", cycle)
		}
		if prevDAVE != nil && daveSess == prevDAVE {
			t.Fatalf("cycle %d reused previous DAVE session pointer %p; expected fresh session", cycle, daveSess)
		}
		if tracked := client.DAVEFactory().TrackedCount(); tracked != 1 {
			t.Fatalf("cycle %d post-Join DAVEFactory.TrackedCount() = %d, want 1", cycle, tracked)
		}
		prevConn = conn
		prevDAVE = daveSess

		beforeFrames := sess.Stats().FramesSent
		waitLiveCondition(t, 3*time.Second, fmt.Sprintf("cycle %d initial frames", cycle), func() bool {
			return sess.Stats().FramesSent >= beforeFrames+minCycleFrames
		})
		assertActiveState(fmt.Sprintf("cycle %d post-join", cycle), sess, env.ChanA1, conn)

		if env.ChanA2 != 0 {
			moveCtx, cancelMove := context.WithTimeout(context.Background(), liveJoinTimeout)
			err := client.Sessions().Move(moveCtx, env.GuildA, env.ChanA2)
			cancelMove()
			if err != nil {
				t.Fatalf("cycle %d Move(ChanA2): %v", cycle, err)
			}
			daveCtx, cancelDAVE := context.WithTimeout(context.Background(), liveDAVEReadyWait)
			_, err = client.Sessions().WaitDAVEReady(daveCtx, env.GuildA)
			cancelDAVE()
			if err != nil {
				t.Fatalf("cycle %d post-Move WaitDAVEReady: %v", cycle, err)
			}

			moveConn := client.VoiceManager().GetConn(env.GuildA)
			if moveConn == nil {
				t.Fatalf("cycle %d VoiceManager.GetConn returned nil after Move", cycle)
			}
			if moveConn == prevConn {
				t.Fatalf("cycle %d Move reused previous VoiceConn pointer %p; expected replacement connection", cycle, moveConn)
			}
			moveDAVE := moveConn.DAVE()
			if moveDAVE == nil {
				t.Fatalf("cycle %d VoiceConn.DAVE() returned nil after Move", cycle)
			}
			if moveDAVE == prevDAVE {
				t.Fatalf("cycle %d Move reused previous DAVE session pointer %p; expected replacement session", cycle, moveDAVE)
			}
			if tracked := client.DAVEFactory().TrackedCount(); tracked != 1 {
				t.Fatalf("cycle %d post-Move DAVEFactory.TrackedCount() = %d, want 1", cycle, tracked)
			}
			prevConn = moveConn
			prevDAVE = moveDAVE

			beforeMoveFrames := sess.Stats().FramesSent
			waitLiveCondition(t, 3*time.Second, fmt.Sprintf("cycle %d post-move frames", cycle), func() bool {
				return sess.Stats().FramesSent >= beforeMoveFrames+minCycleFrames
			})
			assertActiveState(fmt.Sprintf("cycle %d post-move", cycle), sess, env.ChanA2, moveConn)
		}

		prevDisconnectLogs := strings.Count(logBuf.String(), "discord bot voice disconnected externally")
		assertLeaveCleanup(t, fmt.Sprintf("cycle %d", cycle), client, sess, env.GuildA)
		if cycle < env.Cycles {
			waitLeaveDisconnectEcho(t, logBuf, prevDisconnectLogs, leaveEchoDrainTimeout)
		}
		waitRuntimeNearBaseline(t, fmt.Sprintf("after cycle %d leave", cycle), baseRT, runtimeBaselineTimeout, goroutineSlack, fdSlack)
	}

	endRT := observe.CollectRuntimeSnapshot(true, nil)
	t.Logf("L13 cycles=%d baseline_goroutines=%d end_goroutines=%d baseline_fds=%d end_fds=%d",
		env.Cycles, baseRT.Goroutines, endRT.Goroutines, baseRT.OpenFDs, endRT.OpenFDs)
}

// TestLiveL14_OptionalMultiGuildIsolation covers Stage 5C optional multi-guild test L14.
func TestLiveL14_OptionalMultiGuildIsolation(t *testing.T) {
	env := loadLiveEnv(t, true)
	client, _ := newLiveClientAndConnect(t, env, voice.ManagerOptions{})

	joinAndWaitDAVE(t, client, env.GuildA, env.ChanA1)
	joinAndWaitDAVE(t, client, env.GuildB, env.ChanB1)
	if err := client.Sessions().Skip(env.GuildB, 660); err != nil {
		t.Fatalf("Skip guild B to 660 Hz: %v", err)
	}

	sessA, _ := client.Sessions().Get(env.GuildA)
	sessB, _ := client.Sessions().Get(env.GuildB)
	waitLiveCondition(t, 3*time.Second, "both guilds sending audio", func() bool {
		return sessA.Stats().FramesSent >= 25 && sessB.Stats().FramesSent >= 25
	})

	if err := client.Sessions().Skip(env.GuildA, 550); err != nil {
		t.Fatalf("Skip guild A to 550 Hz: %v", err)
	}

	bBeforeLeave := sessB.Stats()
	leaveCtx, cancelLeave := context.WithTimeout(context.Background(), liveLeaveTimeout)
	err := client.Sessions().Leave(leaveCtx, env.GuildA)
	cancelLeave()
	if err != nil {
		t.Fatalf("Leave guild A: %v", err)
	}

	time.Sleep(500 * time.Millisecond)
	bAfterLeave := sessB.Stats()
	if bAfterLeave.FramesSent <= bBeforeLeave.FramesSent+15 {
		t.Fatalf("guild B stalled during/after guild A Leave: before=%d after=%d", bBeforeLeave.FramesSent, bAfterLeave.FramesSent)
	}
	if bAfterLeave.WriteErrors != bBeforeLeave.WriteErrors {
		t.Fatalf("guild B WriteErrors changed during guild A Leave: %d -> %d", bBeforeLeave.WriteErrors, bAfterLeave.WriteErrors)
	}

	leaveBCtx, cancelLeaveB := context.WithTimeout(context.Background(), liveLeaveTimeout)
	defer cancelLeaveB()
	if err := client.Sessions().Leave(leaveBCtx, env.GuildB); err != nil {
		t.Fatalf("Leave guild B: %v", err)
	}
}
