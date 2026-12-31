// ======================================================================
//   MM'"""""`MM            dP   MM'""""'YMM                dP
//   M' .mmm. `M            88   M' .mmm. `M                88
//   M  MMMMMMMM .d8888b. d8888P M  MMMMMooM .d8888b. .d888b88 .d8888b.
//   M  MMM   `M 88'  `88   88   M  MMMMMMMM 88'  `88 88'  `88 88ooood8
//   M. `MMM' .M 88.  .88   88   M. `MMM' .M 88.  .88 88.  .88 88.  ...
//   MM.     .MM `88888P'   dP   MM.     .dM `88888P' `88888P8 `88888P'
//   MMMMMMMMMMM                 MMMMMMMMMMM
// ======================================================================
// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) 2026 Justin Ovens
// Copyright (C) 2026 The GotCode Collective
// Copyright (C) 2026 GOTUNIX Networks
//
// See the LICENSE file in the project root for the full license details
// ======================================================================

package voice

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
)

type fakeTrackSource struct {
	mu             sync.Mutex
	frames         [][]byte
	idx            int
	errAtEOF       error
	nextFn         func(ctx context.Context) ([]byte, error)
	inNext         atomic.Bool
	activeReads    atomic.Int32
	maxActive      atomic.Int32
	closeCount     atomic.Int32
	closedOnInRead atomic.Bool
	closeFn        func() error
}

func (s *fakeTrackSource) NextFrame(ctx context.Context) ([]byte, error) {
	cur := s.activeReads.Add(1)
	for {
		prev := s.maxActive.Load()
		if cur <= prev || s.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	s.inNext.Store(true)
	defer func() {
		s.inNext.Store(false)
		s.activeReads.Add(-1)
	}()

	s.mu.Lock()
	fn := s.nextFn
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idx >= len(s.frames) {
		if s.errAtEOF != nil {
			return nil, s.errAtEOF
		}
		return nil, io.EOF
	}
	f := append([]byte(nil), s.frames[s.idx]...)
	s.idx++
	return f, nil
}

func (s *fakeTrackSource) Close() error {
	if s.inNext.Load() {
		s.closedOnInRead.Store(true)
	}
	s.closeCount.Add(1)
	s.mu.Lock()
	fn := s.closeFn
	s.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return nil
}

// ======================================================================================
// TestAudioSenderPacingDAVEGatingSilenceAndEpochReset
// ======================================================================================
// TestAudioSenderPacingDAVEGatingSilenceAndEpochReset verifies ordered frame delivery,
// DAVE readiness gating, speaking flag enable/disable, silence trail, and epoch reset.
func TestAudioSenderPacingDAVEGatingSilenceAndEpochReset(t *testing.T) {
	st := NewSwitchableTransport()
	tr1 := newFakeTransport()
	tr1.SetDAVEReady(false)
	if err := st.Attach(tr1); err != nil {
		t.Fatalf("Attach(tr1) error: %v", err)
	}

	sender, err := NewAudioSender(st, SenderOptions{
		FrameInterval:      5 * time.Millisecond,
		ResyncThreshold:    15 * time.Millisecond,
		SilenceTrailFrames: 2,
	})
	if err != nil {
		t.Fatalf("NewAudioSender() error: %v", err)
	}
	if err := sender.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer func() { _ = sender.Close(context.Background()) }()

	src := &fakeTrackSource{
		frames: [][]byte{{1}, {2}, {3}},
	}
	if err := sender.SetSource(context.Background(), src); err != nil {
		t.Fatalf("SetSource() error: %v", err)
	}
	if err := sender.ResumeTransport(); err != nil {
		t.Fatalf("ResumeTransport() error: %v", err)
	}

	// While DAVE is not ready, no frames should be sent and src should not advance.
	time.Sleep(15 * time.Millisecond)
	if len(tr1.Frames()) != 0 {
		t.Fatalf("frames sent before DAVE ready: %d", len(tr1.Frames()))
	}

	// Enable DAVE readiness -> 3 frames + 2 silence frames delivered.
	tr1.SetDAVEReady(true)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if len(tr1.Frames()) >= 5 && src.closeCount.Load() == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	frames := tr1.Frames()
	if len(frames) != 5 {
		t.Fatalf("tr1 frame count = %d, want 5 (3 audio + 2 silence)", len(frames))
	}
	if !bytes.Equal(frames[0], []byte{1}) || !bytes.Equal(frames[1], []byte{2}) || !bytes.Equal(frames[2], []byte{3}) {
		t.Fatalf("audio frames = %v, want [1 2 3]", frames[:3])
	}
	if !bytes.Equal(frames[3], discordSilenceFrame()) || !bytes.Equal(frames[4], discordSilenceFrame()) {
		t.Fatalf("silence trail = %v", frames[3:])
	}
	spk := tr1.SpeakingHistory()
	if len(spk) != 2 || spk[0] != disgovoice.SpeakingFlagMicrophone || spk[1] != disgovoice.SpeakingFlagNone {
		t.Fatalf("tr1 speaking history = %v, want [Microphone, None]", spk)
	}

	// Epoch reset on new transport re-sends SpeakingFlagMicrophone.
	if err := sender.PauseTransport(context.Background()); err != nil {
		t.Fatalf("PauseTransport() error: %v", err)
	}
	if _, err := st.Detach(context.Background()); err != nil {
		t.Fatalf("Detach() error: %v", err)
	}
	tr2 := newFakeTransport()
	if err := st.Attach(tr2); err != nil {
		t.Fatalf("Attach(tr2) error: %v", err)
	}
	src2 := &fakeTrackSource{frames: [][]byte{{9}}}
	if err := sender.SetSource(context.Background(), src2); err != nil {
		t.Fatalf("SetSource(src2) error: %v", err)
	}
	if err := sender.ResumeTransport(); err != nil {
		t.Fatalf("ResumeTransport(tr2) error: %v", err)
	}
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if len(tr2.Frames()) >= 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	spk2 := tr2.SpeakingHistory()
	if len(spk2) == 0 || spk2[0] != disgovoice.SpeakingFlagMicrophone {
		t.Fatalf("tr2 speaking history = %v, want initial SpeakingFlagMicrophone", spk2)
	}
}

// ======================================================================================
// TestAudioSenderSourceOwnershipBoundaries
// ======================================================================================
// TestAudioSenderSourceOwnershipBoundaries verifies deterministic ownership
// transfer when SetSource expires before acceptance vs after acceptance, and no
// concurrent NextFrame or close-during-read.
func TestAudioSenderSourceOwnershipBoundaries(t *testing.T) {
	t.Run("CallerRetainsOnExpireBeforeAcceptance", func(t *testing.T) {
		st := NewSwitchableTransport()
		tr := newFakeTransport()
		_ = st.Attach(tr)
		sender, err := NewAudioSender(st, SenderOptions{FrameInterval: 5 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewAudioSender() error: %v", err)
		}
		_ = sender.Start()
		defer func() { _ = sender.Close(context.Background()) }()

		// Block the loop inside src1.NextFrame ignoring cancellation.
		readEntered := make(chan struct{})
		releaseRead := make(chan struct{})
		src1 := &fakeTrackSource{
			nextFn: func(context.Context) ([]byte, error) {
				close(readEntered)
				<-releaseRead
				return nil, io.EOF
			},
		}
		if err := sender.SetSource(context.Background(), src1); err != nil {
			t.Fatalf("SetSource(src1) error: %v", err)
		}
		_ = sender.ResumeTransport()
		<-readEntered

		src2 := &fakeTrackSource{frames: [][]byte{{1}}}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		defer cancel()
		if err := sender.SetSource(ctx, src2); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("SetSource(src2) = %v, want DeadlineExceeded", err)
		}

		// Release src1; src2 must never have been read or closed by AudioSender.
		close(releaseRead)
		if err := sender.Close(context.Background()); err != nil {
			t.Fatalf("Close() error: %v", err)
		}
		if src2.closeCount.Load() != 0 {
			t.Fatalf("src2 closeCount = %d, want 0 (caller retained ownership)", src2.closeCount.Load())
		}
		if src1.closedOnInRead.Load() || src1.maxActive.Load() > 1 {
			t.Fatalf("src1 violated read/close safety: closedOnInRead=%v maxActive=%d", src1.closedOnInRead.Load(), src1.maxActive.Load())
		}
	})

	t.Run("PauseCooperativeAndNonCooperativeRead", func(t *testing.T) {
		st := NewSwitchableTransport()
		tr := newFakeTransport()
		_ = st.Attach(tr)
		sender, err := NewAudioSender(st, SenderOptions{FrameInterval: 5 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewAudioSender() error: %v", err)
		}
		_ = sender.Start()
		defer func() { _ = sender.Close(context.Background()) }()

		// Cooperative read unblocks on PauseTransport and preserves source.
		coopEntered := make(chan struct{})
		coopSrc := &fakeTrackSource{
			nextFn: func(ctx context.Context) ([]byte, error) {
				select {
				case <-coopEntered:
				default:
					close(coopEntered)
				}
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		if err := sender.SetSource(context.Background(), coopSrc); err != nil {
			t.Fatalf("SetSource(coop) error: %v", err)
		}
		_ = sender.ResumeTransport()
		<-coopEntered

		if err := sender.PauseTransport(context.Background()); err != nil {
			t.Fatalf("PauseTransport(coop) error: %v", err)
		}
		if coopSrc.closeCount.Load() != 0 {
			t.Fatalf("PauseTransport closed retained source")
		}
		if err := sender.ClearSource(context.Background()); err != nil {
			t.Fatalf("ClearSource() error: %v", err)
		}
		if coopSrc.closeCount.Load() != 1 {
			t.Fatalf("ClearSource closeCount = %d, want 1", coopSrc.closeCount.Load())
		}

		// Non-cooperative read causes PauseTransport timeout and blocks ResumeTransport.
		nonCoopEntered := make(chan struct{})
		releaseNonCoop := make(chan struct{})
		nonCoopSrc := &fakeTrackSource{
			nextFn: func(context.Context) ([]byte, error) {
				close(nonCoopEntered)
				<-releaseNonCoop
				return nil, io.EOF
			},
		}
		if err := sender.SetSource(context.Background(), nonCoopSrc); err != nil {
			t.Fatalf("SetSource(nonCoop) error: %v", err)
		}
		_ = sender.ResumeTransport()
		<-nonCoopEntered

		pCtx, pCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer pCancel()
		if err := sender.PauseTransport(pCtx); !errors.Is(err, ErrPauseTimeout) {
			t.Fatalf("PauseTransport(nonCoop) = %v, want ErrPauseTimeout", err)
		}
		if err := sender.ResumeTransport(); !errors.Is(err, ErrSenderNotQuiescent) {
			t.Fatalf("ResumeTransport while not quiescent = %v, want ErrSenderNotQuiescent", err)
		}

		// Close with non-cooperative source still blocked returns ErrSenderShutdownTimeout without closing src during read.
		cCtx, cCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cCancel()
		if err := sender.Close(cCtx); !errors.Is(err, ErrSenderShutdownTimeout) {
			t.Fatalf("Close(nonCoop) = %v, want ErrSenderShutdownTimeout", err)
		}
		if nonCoopSrc.closedOnInRead.Load() {
			t.Fatal("source was closed while NextFrame was still active")
		}

		close(releaseNonCoop)
		if err := sender.WaitClosed(context.Background()); err != nil {
			t.Fatalf("WaitClosed() after release error: %v", err)
		}
		if nonCoopSrc.closeCount.Load() != 1 {
			t.Fatalf("nonCoopSrc closeCount = %d, want 1", nonCoopSrc.closeCount.Load())
		}
	})

	t.Run("AcceptedBeforeCallerContextExpires", func(t *testing.T) {
		st := NewSwitchableTransport()
		tr := newFakeTransport()
		_ = st.Attach(tr)
		sender, err := NewAudioSender(st, SenderOptions{FrameInterval: 5 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewAudioSender() error: %v", err)
		}
		_ = sender.Start()
		defer func() { _ = sender.Close(context.Background()) }()

		closingOld := make(chan struct{})
		releaseOldClose := make(chan struct{})
		src1 := &fakeTrackSource{
			frames: [][]byte{{1}},
			closeFn: func() error {
				close(closingOld)
				<-releaseOldClose
				return nil
			},
		}
		if err := sender.SetSource(context.Background(), src1); err != nil {
			t.Fatalf("SetSource(src1) error: %v", err)
		}

		src2 := &fakeTrackSource{frames: [][]byte{{7}}}
		ctx2, cancel2 := context.WithCancel(context.Background())
		setErr := make(chan error, 1)
		go func() {
			setErr <- sender.SetSource(ctx2, src2)
		}()

		// closingOld fires strictly after handleCmd set cmd.accepted = true.
		<-closingOld
		cancel2()
		if err := <-setErr; err != nil {
			t.Fatalf("SetSource(src2) after acceptance = %v, want nil", err)
		}

		close(releaseOldClose)
		if err := sender.ResumeTransport(); err != nil {
			t.Fatalf("ResumeTransport() error: %v", err)
		}

		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			if src2.closeCount.Load() == 1 && len(tr.Frames()) >= 1 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err := sender.Close(context.Background()); err != nil {
			t.Fatalf("Close() error: %v", err)
		}
		if src2.closeCount.Load() != 1 || src2.closedOnInRead.Load() {
			t.Fatalf("src2 closeCount=%d closedOnInRead=%v, want 1/false", src2.closeCount.Load(), src2.closedOnInRead.Load())
		}
		if len(tr.Frames()) == 0 || !bytes.Equal(tr.Frames()[0], []byte{7}) {
			t.Fatalf("expected accepted src2 frame [7] on transport, got %v", tr.Frames())
		}
	})
}

// ======================================================================================
// TestAudioSenderResumeTransportNonBlockingWhileLoopBusy
// ======================================================================================
// TestAudioSenderResumeTransportNonBlockingWhileLoopBusy verifies that ResumeTransport
// does not block on an unbuffered command channel when the pacing loop is busy.
func TestAudioSenderResumeTransportNonBlockingWhileLoopBusy(t *testing.T) {
	st := NewSwitchableTransport()
	tr := newFakeTransport()
	_ = st.Attach(tr)
	sender, err := NewAudioSender(st, SenderOptions{FrameInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewAudioSender() error: %v", err)
	}
	_ = sender.Start()
	defer func() { _ = sender.Close(context.Background()) }()

	closingOld := make(chan struct{})
	releaseOldClose := make(chan struct{})
	src1 := &fakeTrackSource{
		frames: [][]byte{{1}},
		closeFn: func() error {
			close(closingOld)
			<-releaseOldClose
			return nil
		},
	}
	if err := sender.SetSource(context.Background(), src1); err != nil {
		t.Fatalf("SetSource(src1) error: %v", err)
	}

	src2 := &fakeTrackSource{frames: [][]byte{{2}}}
	setDone := make(chan error, 1)
	go func() {
		setDone <- sender.SetSource(context.Background(), src2)
	}()
	<-closingOld

	// Loop is blocked in handleCmd (src1.Close); ResumeTransport must return immediately.
	resumeDone := make(chan error, 1)
	go func() {
		resumeDone <- sender.ResumeTransport()
	}()
	select {
	case err := <-resumeDone:
		if err != nil {
			t.Fatalf("ResumeTransport() error: %v", err)
		}
	case <-time.After(200 * time.Millisecond):
		close(releaseOldClose)
		t.Fatal("ResumeTransport() blocked while pacing loop was busy")
	}

	close(releaseOldClose)
	if err := <-setDone; err != nil {
		t.Fatalf("SetSource(src2) error: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(tr.Frames()) < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if len(tr.Frames()) == 0 || !bytes.Equal(tr.Frames()[0], []byte{2}) {
		t.Fatalf("expected src2 frame [2] after non-blocking ResumeTransport, got %v", tr.Frames())
	}
}

type capturedRecord struct {
	level   slog.Level
	msg     string
	guildID uint64
	hasErr  bool
}

type sharedLogSink struct {
	mu      sync.Mutex
	records []capturedRecord
	notify  chan string
}

type sharedLogHandler struct {
	sink  *sharedLogSink
	attrs []slog.Attr
}

func newSharedLogSink() *sharedLogSink {
	return &sharedLogSink{notify: make(chan string, 128)}
}

func (s *sharedLogSink) handler() slog.Handler {
	return &sharedLogHandler{sink: s}
}

func (s *sharedLogSink) count(msg string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.records {
		if r.msg == msg {
			n++
		}
	}
	return n
}

func (s *sharedLogSink) waitFor(t *testing.T, substr string) capturedRecord {
	t.Helper()
	deadline := time.After(time.Second)
	for {
		s.mu.Lock()
		for _, r := range s.records {
			if strings.Contains(r.msg, substr) {
				s.mu.Unlock()
				return r
			}
		}
		s.mu.Unlock()
		select {
		case <-s.notify:
		case <-deadline:
			t.Fatalf("timed out waiting for log containing %q", substr)
		}
	}
}

func (h *sharedLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *sharedLogHandler) Handle(_ context.Context, r slog.Record) error {
	rec := capturedRecord{level: r.Level, msg: r.Message}
	inspect := func(a slog.Attr) {
		if a.Key == "guild_id" {
			rec.guildID = a.Value.Uint64()
		}
		if a.Key == "err" && a.Value.Any() != nil {
			rec.hasErr = true
		}
	}
	for _, a := range h.attrs {
		inspect(a)
	}
	r.Attrs(func(a slog.Attr) bool {
		inspect(a)
		return true
	})
	h.sink.mu.Lock()
	h.sink.records = append(h.sink.records, rec)
	h.sink.mu.Unlock()
	select {
	case h.sink.notify <- r.Message:
	default:
	}
	return nil
}

func (h *sharedLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	combined := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	combined = append(combined, h.attrs...)
	combined = append(combined, attrs...)
	return &sharedLogHandler{sink: h.sink, attrs: combined}
}

func (h *sharedLogHandler) WithGroup(string) slog.Handler { return h }

// ======================================================================================
// TestAudioSenderDiagnostics
// ======================================================================================
// TestAudioSenderDiagnostics verifies structured one-shot/transition logging for DAVE
// gating, first frame transmission, normal EOF, source errors, and speaking/write errors.
func TestAudioSenderDiagnostics(t *testing.T) {
	t.Run("DAVETransitionFirstFrameAndNormalEOFNoSpam", func(t *testing.T) {
		sink := newSharedLogSink()
		st := NewSwitchableTransport()
		tr := newFakeTransport()
		tr.SetDAVEReady(false)
		_ = st.Attach(tr)

		sender, err := NewAudioSender(st, SenderOptions{
			GuildID:       777,
			Logger:        slog.New(sink.handler()),
			FrameInterval: 2 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewAudioSender() error: %v", err)
		}
		_ = sender.Start()
		defer func() { _ = sender.Close(context.Background()) }()

		src := &fakeTrackSource{frames: [][]byte{{1}, {2}, {3}}}
		if err := sender.SetSource(context.Background(), src); err != nil {
			t.Fatalf("SetSource() error: %v", err)
		}
		if err := sender.ResumeTransport(); err != nil {
			t.Fatalf("ResumeTransport() error: %v", err)
		}

		rec := sink.waitFor(t, "waiting for DAVE readiness")
		if rec.guildID != 777 {
			t.Fatalf("DAVE wait log guild_id = %d, want 777", rec.guildID)
		}
		time.Sleep(15 * time.Millisecond)
		if got := sink.count("audio sender waiting for DAVE readiness"); got != 1 {
			t.Fatalf("DAVE waiting log count = %d, want 1 (no per-tick spam)", got)
		}

		tr.SetDAVEReady(true)
		sink.waitFor(t, "DAVE readiness active")
		first := sink.waitFor(t, "transmitted first Opus frame")
		if first.guildID != 777 {
			t.Fatalf("first frame log guild_id = %d, want 777", first.guildID)
		}
		sink.waitFor(t, "reached end of stream")

		if got := sink.count("audio sender transmitted first Opus frame"); got != 1 {
			t.Fatalf("first frame log count = %d, want 1", got)
		}
		if got := sink.count("audio source read failed"); got != 0 {
			t.Fatalf("unexpected source error log count = %d on normal EOF", got)
		}
	})

	t.Run("SourceErrorLogged", func(t *testing.T) {
		sink := newSharedLogSink()
		st := NewSwitchableTransport()
		tr := newFakeTransport()
		_ = st.Attach(tr)

		sender, err := NewAudioSender(st, SenderOptions{
			GuildID:       888,
			Logger:        slog.New(sink.handler()),
			FrameInterval: 2 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewAudioSender() error: %v", err)
		}
		_ = sender.Start()
		defer func() { _ = sender.Close(context.Background()) }()

		src := &fakeTrackSource{errAtEOF: errors.New("decode boom")}
		if err := sender.SetSource(context.Background(), src); err != nil {
			t.Fatalf("SetSource() error: %v", err)
		}
		_ = sender.ResumeTransport()

		rec := sink.waitFor(t, "audio source read failed")
		if rec.guildID != 888 || !rec.hasErr {
			t.Fatalf("source error log = %+v, want guild_id=888 hasErr=true", rec)
		}
		if got := sink.count("audio track reached end of stream"); got != 0 {
			t.Fatalf("EOF logged on error path (%d)", got)
		}
	})

	t.Run("SpeakingAndWriteErrorsLoggedOnce", func(t *testing.T) {
		sink := newSharedLogSink()
		st := NewSwitchableTransport()
		tr := newFakeTransport()
		var failSpeak atomic.Bool
		failSpeak.Store(true)
		tr.speakFn = func(context.Context, disgovoice.SpeakingFlags) error {
			if failSpeak.Load() {
				return errors.New("speak boom")
			}
			return nil
		}
		tr.writeFn = func(context.Context, []byte) error {
			return errors.New("udp boom")
		}
		_ = st.Attach(tr)

		sender, err := NewAudioSender(st, SenderOptions{
			GuildID:       999,
			Logger:        slog.New(sink.handler()),
			FrameInterval: 2 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewAudioSender() error: %v", err)
		}
		_ = sender.Start()
		defer func() { _ = sender.Close(context.Background()) }()

		src := &fakeTrackSource{frames: [][]byte{{1}, {2}, {3}, {4}}}
		if err := sender.SetSource(context.Background(), src); err != nil {
			t.Fatalf("SetSource() error: %v", err)
		}
		_ = sender.ResumeTransport()

		speakRec := sink.waitFor(t, "failed to set Discord speaking state")
		if speakRec.guildID != 999 || !speakRec.hasErr {
			t.Fatalf("speak error log = %+v, want guild_id=999 hasErr=true", speakRec)
		}
		time.Sleep(15 * time.Millisecond)
		if got := sink.count("failed to set Discord speaking state"); got != 1 {
			t.Fatalf("speak error log count = %d, want 1", got)
		}

		failSpeak.Store(false)
		writeRec := sink.waitFor(t, "failed to write Opus frame")
		if writeRec.guildID != 999 || !writeRec.hasErr {
			t.Fatalf("write error log = %+v, want guild_id=999 hasErr=true", writeRec)
		}
		sink.waitFor(t, "reached end of stream")
		if got := sink.count("failed to write Opus frame"); got != 1 {
			t.Fatalf("write error log count = %d, want 1 across 4 failed frames", got)
		}
	})
}

type trackEndEvent struct {
	guildID snowflake.ID
	trackID uint64
	reason  TrackEndReason
	err     error
}

func TestAudioSenderPlaybackPauseAndResume(t *testing.T) {
	st := NewSwitchableTransport()
	tr := newFakeTransport()
	_ = st.Attach(tr)

	var endCount atomic.Int32
	eofCh := make(chan struct{}, 1)
	sender, err := NewAudioSender(st, SenderOptions{
		GuildID:       501,
		FrameInterval: 2 * time.Millisecond,
		OnTrackEnded: func(guildID snowflake.ID, trackID uint64, reason TrackEndReason, err error) {
			endCount.Add(1)
			if reason == TrackEndEOF {
				select {
				case eofCh <- struct{}{}:
				default:
				}
			}
		},
	})
	if err != nil {
		t.Fatalf("NewAudioSender() error: %v", err)
	}
	if err := sender.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer func() { _ = sender.Close(context.Background()) }()

	// Blocking first read to verify pause cancellation does not close source or fire OnTrackEnded.
	readStarted := make(chan struct{}, 1)
	var gate atomic.Bool
	var calls atomic.Int32
	src := &fakeTrackSource{
		nextFn: func(ctx context.Context) ([]byte, error) {
			c := calls.Add(1)
			if c == 1 && !gate.Load() {
				select {
				case readStarted <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return nil, ctx.Err()
			}
			if c <= 3 {
				return []byte{byte(c)}, nil
			}
			return nil, io.EOF
		},
	}

	if err := sender.SetSourceWithID(context.Background(), 42, src); err != nil {
		t.Fatalf("SetSourceWithID() error: %v", err)
	}
	if err := sender.ResumeTransport(); err != nil {
		t.Fatalf("ResumeTransport() error: %v", err)
	}

	<-readStarted
	if err := sender.SetPlaybackPaused(context.Background(), true); err != nil {
		t.Fatalf("SetPlaybackPaused(true) error: %v", err)
	}
	if !sender.PlaybackPaused() {
		t.Fatal("PlaybackPaused() = false, want true")
	}
	if src.closeCount.Load() != 0 {
		t.Fatalf("source closed on pause (%d), want 0", src.closeCount.Load())
	}
	if endCount.Load() != 0 {
		t.Fatalf("OnTrackEnded count on pause = %d, want 0", endCount.Load())
	}

	callsAtPause := calls.Load()
	time.Sleep(15 * time.Millisecond)
	if got := calls.Load(); got != callsAtPause {
		t.Fatalf("NextFrame called while playback paused: got %d, want %d", got, callsAtPause)
	}

	gate.Store(true)
	if err := sender.SetPlaybackPaused(context.Background(), false); err != nil {
		t.Fatalf("SetPlaybackPaused(false) error: %v", err)
	}
	if sender.PlaybackPaused() {
		t.Fatal("PlaybackPaused() = true after resume, want false")
	}

	select {
	case <-eofCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for TrackEndEOF after resume")
	}
	if endCount.Load() != 1 {
		t.Fatalf("OnTrackEnded count = %d, want 1", endCount.Load())
	}
	tr.mu.Lock()
	numFrames := len(tr.frames)
	tr.mu.Unlock()
	if numFrames == 0 {
		t.Fatal("expected Opus writes after resuming")
	}
}

func TestAudioSenderTrackCompletionNotifications(t *testing.T) {
	newSenderWithEvents := func(t *testing.T) (*AudioSender, chan trackEndEvent) {
		t.Helper()
		st := NewSwitchableTransport()
		tr := newFakeTransport()
		_ = st.Attach(tr)
		events := make(chan trackEndEvent, 8)
		sender, err := NewAudioSender(st, SenderOptions{
			GuildID:       777,
			FrameInterval: 2 * time.Millisecond,
			OnTrackEnded: func(guildID snowflake.ID, trackID uint64, reason TrackEndReason, err error) {
				events <- trackEndEvent{guildID: guildID, trackID: trackID, reason: reason, err: err}
			},
		})
		if err != nil {
			t.Fatalf("NewAudioSender() error: %v", err)
		}
		if err := sender.Start(); err != nil {
			t.Fatalf("Start() error: %v", err)
		}
		_ = sender.ResumeTransport()
		return sender, events
	}

	t.Run("EOFAndEmptyAndErrorAndReset", func(t *testing.T) {
		sender, events := newSenderWithEvents(t)
		defer func() { _ = sender.Close(context.Background()) }()

		// 1. Read error -> TrackEndError, AudioSender.Err() set.
		wantErr := errors.New("boom")
		srcErr := &fakeTrackSource{
			nextFn: func(_ context.Context) ([]byte, error) {
				return nil, wantErr
			},
		}
		if err := sender.SetSourceWithID(context.Background(), 10, srcErr); err != nil {
			t.Fatalf("SetSourceWithID(10) error: %v", err)
		}
		ev := <-events
		if ev.guildID != 777 || ev.trackID != 10 || ev.reason != TrackEndError || !errors.Is(ev.err, wantErr) {
			t.Fatalf("error event = %+v, want guild=777 track=10 TrackEndError", ev)
		}
		if !errors.Is(sender.Err(), wantErr) {
			t.Fatalf("sender.Err() = %v, want %v", sender.Err(), wantErr)
		}

		// 2. Installing a new source resets AudioSender.Err(); EOF -> TrackEndEOF.
		srcEOF := &fakeTrackSource{frames: [][]byte{{1, 2}}}
		if err := sender.SetSourceWithID(context.Background(), 11, srcEOF); err != nil {
			t.Fatalf("SetSourceWithID(11) error: %v", err)
		}
		ev = <-events
		if ev.guildID != 777 || ev.trackID != 11 || ev.reason != TrackEndEOF || ev.err != nil {
			t.Fatalf("eof event = %+v, want guild=777 track=11 TrackEndEOF nil err", ev)
		}
		if sender.Err() != nil {
			t.Fatalf("sender.Err() after new source EOF = %v, want nil", sender.Err())
		}

		// 3. Empty frame -> TrackEndEmptyFrame.
		srcEmpty := &fakeTrackSource{frames: [][]byte{{}}}
		if err := sender.SetSourceWithID(context.Background(), 12, srcEmpty); err != nil {
			t.Fatalf("SetSourceWithID(12) error: %v", err)
		}
		ev = <-events
		if ev.guildID != 777 || ev.trackID != 12 || ev.reason != TrackEndEmptyFrame || !errors.Is(ev.err, ErrEmptyAudioFrame) {
			t.Fatalf("empty event = %+v, want guild=777 track=12 TrackEndEmptyFrame", ev)
		}
	})

	t.Run("ReplacementAndClearDoNotNotify", func(t *testing.T) {
		sender, events := newSenderWithEvents(t)
		defer func() { _ = sender.Close(context.Background()) }()

		src1 := &fakeTrackSource{
			nextFn: func(ctx context.Context) ([]byte, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		if err := sender.SetSourceWithID(context.Background(), 21, src1); err != nil {
			t.Fatalf("SetSourceWithID(21) error: %v", err)
		}

		src2 := &fakeTrackSource{
			nextFn: func(ctx context.Context) ([]byte, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		if err := sender.SetSourceWithID(context.Background(), 22, src2); err != nil {
			t.Fatalf("SetSourceWithID(22) error: %v", err)
		}
		if err := sender.ClearSource(context.Background()); err != nil {
			t.Fatalf("ClearSource() error: %v", err)
		}

		time.Sleep(20 * time.Millisecond)
		select {
		case ev := <-events:
			t.Fatalf("unexpected OnTrackEnded event on replace/clear: %+v", ev)
		default:
		}
	})
}

func TestAudioSenderPlaybackPauseConcurrentRace(t *testing.T) {
	st := NewSwitchableTransport()
	tr := newFakeTransport()
	_ = st.Attach(tr)

	sender, err := NewAudioSender(st, SenderOptions{
		GuildID:       888,
		FrameInterval: time.Millisecond,
		OnTrackEnded:  func(snowflake.ID, uint64, TrackEndReason, error) {},
	})
	if err != nil {
		t.Fatalf("NewAudioSender() error: %v", err)
	}
	if err := sender.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer func() { _ = sender.Close(context.Background()) }()
	_ = sender.ResumeTransport()

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			for j := 0; j < 15; j++ {
				_ = sender.SetPlaybackPaused(context.Background(), j%2 == 0)
				src := &fakeTrackSource{frames: [][]byte{{1}, {2}}}
				if err := sender.SetSourceWithID(context.Background(), id*100+uint64(j), src); err != nil {
					_ = src.Close()
				}
				_ = sender.PlaybackPaused()
				if j%3 == 0 {
					_ = sender.ClearSource(context.Background())
				}
			}
		}(uint64(i + 1))
	}
	wg.Wait()
}

func TestAudioSenderSetSourceOwnershipContract(t *testing.T) {
	t.Run("ReplacedSourceCloseErrorDoesNotFailNewSource", func(t *testing.T) {
		st := NewSwitchableTransport()
		tr := newFakeTransport()
		_ = st.Attach(tr)

		sender, err := NewAudioSender(st, SenderOptions{GuildID: 901, FrameInterval: 2 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewAudioSender() error: %v", err)
		}
		_ = sender.Start()
		defer func() { _ = sender.Close(context.Background()) }()

		src1 := &fakeTrackSource{
			frames: [][]byte{{1}},
			closeFn: func() error {
				return errors.New("old close error")
			},
		}
		if err := sender.SetSourceWithID(context.Background(), 1, src1); err != nil {
			t.Fatalf("SetSourceWithID(1) error: %v", err)
		}

		src2 := &fakeTrackSource{frames: [][]byte{{2}}}
		if err := sender.SetSourceWithID(context.Background(), 2, src2); err != nil {
			t.Fatalf("SetSourceWithID(2) = %v, want nil despite old close error", err)
		}
		if src1.closeCount.Load() != 1 {
			t.Fatalf("src1 closeCount = %d, want 1", src1.closeCount.Load())
		}
		if src2.closeCount.Load() != 0 {
			t.Fatalf("src2 closeCount = %d, want 0 while owned by sender", src2.closeCount.Load())
		}
		if err := sender.Close(context.Background()); err != nil {
			t.Fatalf("Close() error: %v", err)
		}
		if src2.closeCount.Load() != 1 {
			t.Fatalf("src2 closeCount after Close = %d, want 1", src2.closeCount.Load())
		}
	})

	t.Run("ConcurrentCloseAfterAcceptanceReturnsNil", func(t *testing.T) {
		st := NewSwitchableTransport()
		tr := newFakeTransport()
		_ = st.Attach(tr)

		sender, err := NewAudioSender(st, SenderOptions{GuildID: 902, FrameInterval: 2 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewAudioSender() error: %v", err)
		}
		_ = sender.Start()

		acceptedOldClose := make(chan struct{})
		releaseOldClose := make(chan struct{})
		src1 := &fakeTrackSource{
			frames: [][]byte{{1}},
			closeFn: func() error {
				close(acceptedOldClose)
				<-releaseOldClose
				return nil
			},
		}
		if err := sender.SetSourceWithID(context.Background(), 1, src1); err != nil {
			t.Fatalf("SetSourceWithID(1) error: %v", err)
		}

		src2 := &fakeTrackSource{frames: [][]byte{{2}}}
		setErr := make(chan error, 1)
		go func() {
			setErr <- sender.SetSourceWithID(context.Background(), 2, src2)
		}()

		<-acceptedOldClose
		// Trigger sender shutdown immediately after cmd2 was accepted, while old close blocks.
		sender.BeginClose()
		close(releaseOldClose)
		if err := sender.WaitClosed(context.Background()); err != nil {
			t.Fatalf("WaitClosed() error: %v", err)
		}
		if err := <-setErr; err != nil {
			t.Fatalf("SetSourceWithID(2) after acceptance + concurrent Close = %v, want nil", err)
		}
		if src1.closeCount.Load() != 1 || src2.closeCount.Load() != 1 {
			t.Fatalf("closeCounts src1=%d src2=%d, want 1/1", src1.closeCount.Load(), src2.closeCount.Load())
		}
	})
}

type senderCaptureHandler struct {
	mu     sync.Mutex
	events []map[string]any
}

func (h *senderCaptureHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *senderCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "youtube startup stage" {
		return nil
	}
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.events = append(h.events, attrs)
	h.mu.Unlock()
	return nil
}

func (h *senderCaptureHandler) WithAttrs(attrs []slog.Attr) slog.Handler { return h }
func (h *senderCaptureHandler) WithGroup(_ string) slog.Handler        { return h }

func (h *senderCaptureHandler) Stages() []map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]map[string]any, len(h.events))
	copy(out, h.events)
	return out
}

func TestAudioSenderStartupTimingInstrumentation(t *testing.T) {
	handler := &senderCaptureHandler{}
	logger := slog.New(handler)

	st := NewSwitchableTransport()
	tr := newFakeTransport()
	tr.SetDAVEReady(false)
	_ = st.Attach(tr)

	sender, err := NewAudioSender(st, SenderOptions{
		GuildID:       903,
		Logger:        logger,
		FrameInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewAudioSender() error: %v", err)
	}
	if err := sender.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer func() { _ = sender.Close(context.Background()) }()

	trace := audio.NewStartupTrace("youtube", 903, logger)
	trace.SetTrackID(17)
	trace.MarkDecodeStart()

	inner := &fakeTrackSource{frames: [][]byte{{0xF8, 0xFF, 0xFE}, {0xF8, 0xFF, 0xFE}}}
	src := audio.NewStartupTrackSource(inner, trace)
	if err := sender.SetSourceWithID(context.Background(), 17, src); err != nil {
		t.Fatalf("SetSourceWithID() error: %v", err)
	}
	if err := sender.ResumeTransport(); err != nil {
		t.Fatalf("ResumeTransport() error: %v", err)
	}

	// Let sender observe DAVE not ready, then mark DAVE ready.
	time.Sleep(15 * time.Millisecond)
	tr.SetDAVEReady(true)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if len(handler.Stages()) >= 4 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	stages := handler.Stages()
	wantOrder := []string{"dave_ready", "first_pcm_frame", "first_packet_sent", "startup_complete"}
	if len(stages) != len(wantOrder) {
		t.Fatalf("got %d startup stage events, want %d: %+v", len(stages), len(wantOrder), stages)
	}
	for i, want := range wantOrder {
		if stages[i]["stage"] != want {
			t.Fatalf("stage[%d] = %v, want %s (all=%+v)", i, stages[i]["stage"], want, stages)
		}
		if stages[i]["playback_id"] != trace.PlaybackID() {
			t.Fatalf("stage[%d] playback_id = %v, want %s", i, stages[i]["playback_id"], trace.PlaybackID())
		}
		if stages[i]["track_id"] != uint64(17) {
			t.Fatalf("stage[%d] track_id = %v, want 17", i, stages[i]["track_id"])
		}
		if stages[i]["status"] != "ok" {
			t.Fatalf("stage[%d] status = %v, want ok", i, stages[i]["status"])
		}
	}
	if waited, ok := stages[0]["waited"].(bool); !ok || !waited {
		t.Fatalf("expected dave_ready waited=true, got %v", stages[0]["waited"])
	}
}

type allMessagesCaptureHandler struct {
	mu      sync.Mutex
	records []struct {
		msg   string
		attrs map[string]any
	}
}

func (h *allMessagesCaptureHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *allMessagesCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, struct {
		msg   string
		attrs map[string]any
	}{msg: r.Message, attrs: attrs})
	h.mu.Unlock()
	return nil
}

func (h *allMessagesCaptureHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *allMessagesCaptureHandler) WithGroup(_ string) slog.Handler        { return h }

func (h *allMessagesCaptureHandler) Find(msg string) []map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []map[string]any
	for _, rec := range h.records {
		if rec.msg == msg {
			out = append(out, rec.attrs)
		}
	}
	return out
}

type testTransitionSource struct {
	*fakeTrackSource
	prevID uint64
}

func (t *testTransitionSource) TransitionPrevTrackID() uint64 { return t.prevID }

func TestAudioSenderTransitionTimingInstrumentation(t *testing.T) {
	handler := &allMessagesCaptureHandler{}
	logger := slog.New(handler)

	st := NewSwitchableTransport()
	tr := newFakeTransport()
	tr.SetDAVEReady(true)
	_ = st.Attach(tr)

	endedCh := make(chan uint64, 4)
	sender, err := NewAudioSender(st, SenderOptions{
		GuildID:            904,
		Logger:             logger,
		FrameInterval:      5 * time.Millisecond,
		SilenceTrailFrames: 2,
		OnTrackEnded: func(_ snowflake.ID, trackID uint64, _ TrackEndReason, _ error) {
			endedCh <- trackID
		},
	})
	if err != nil {
		t.Fatalf("NewAudioSender() error: %v", err)
	}
	if err := sender.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer func() { _ = sender.Close(context.Background()) }()

	if err := sender.SetSourceWithID(context.Background(), 11, &fakeTrackSource{frames: [][]byte{{0xF8, 0xFF, 0xFE}}}); err != nil {
		t.Fatalf("SetSourceWithID(11) error: %v", err)
	}
	if err := sender.ResumeTransport(); err != nil {
		t.Fatalf("ResumeTransport() error: %v", err)
	}

	select {
	case id := <-endedCh:
		if id != 11 {
			t.Fatalf("ended trackID = %d, want 11", id)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for track 11 EOF")
	}

	// Install track 12 as an automatic transition from track 11.
	src12 := &testTransitionSource{
		fakeTrackSource: &fakeTrackSource{frames: [][]byte{{0xF8, 0xFF, 0xFE}, {0xF8, 0xFF, 0xFE}}},
		prevID:          11,
	}
	if err := sender.SetSourceWithID(context.Background(), 12, src12); err != nil {
		t.Fatalf("SetSourceWithID(12) error: %v", err)
	}

	select {
	case id := <-endedCh:
		if id != 12 {
			t.Fatalf("ended trackID = %d, want 12", id)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for track 12 EOF")
	}

	// Install track 13 WITHOUT transition marker (simulating manual Play after idle) -> no transition_total_ms.
	if err := sender.SetSourceWithID(context.Background(), 13, &fakeTrackSource{frames: [][]byte{{0xF8, 0xFF, 0xFE}}}); err != nil {
		t.Fatalf("SetSourceWithID(13) error: %v", err)
	}
	select {
	case <-endedCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for track 13 EOF")
	}

	eofs := handler.Find("audio track reached end of stream")
	if len(eofs) < 2 {
		t.Fatalf("expected >= 2 EOF logs, got %d", len(eofs))
	}
	if eofs[0]["track_id"] != uint64(11) {
		t.Fatalf("EOF[0] track_id = %v, want 11", eofs[0]["track_id"])
	}
	if ms, ok := eofs[0]["flush_silence_ms"].(int64); !ok || ms < 0 {
		t.Fatalf("EOF[0] flush_silence_ms = %v, want >= 0", eofs[0]["flush_silence_ms"])
	}

	firstFrames := handler.Find("audio sender transmitted first Opus frame")
	if len(firstFrames) != 3 {
		t.Fatalf("expected 3 first-frame logs, got %d: %+v", len(firstFrames), firstFrames)
	}
	if _, hasTransition := firstFrames[0]["transition_total_ms"]; hasTransition {
		t.Fatalf("track 11 should not log transition_total_ms: %+v", firstFrames[0])
	}
	if firstFrames[1]["prev_track_id"] != uint64(11) || firstFrames[1]["track_id"] != uint64(12) {
		t.Fatalf("track 12 transition IDs = %+v", firstFrames[1])
	}
	if ms, ok := firstFrames[1]["transition_total_ms"].(int64); !ok || ms < 0 {
		t.Fatalf("track 12 transition_total_ms = %v, want >= 0", firstFrames[1]["transition_total_ms"])
	}
	if _, hasTransition := firstFrames[2]["transition_total_ms"]; hasTransition {
		t.Fatalf("track 13 without transition marker should not log transition_total_ms: %+v", firstFrames[2])
	}
}

type genTestSource struct {
	audio.TrackSource
	gen uint64
}

func (g *genTestSource) SourceGen() uint64 { return g.gen }

func TestAudioSenderOnFirstFrameCallbackContract(t *testing.T) {
	st := NewSwitchableTransport()
	tr := newFakeTransport()
	tr.SetDAVEReady(true)
	_ = st.Attach(tr)

	type ffEvent struct {
		guildID   snowflake.ID
		trackID   uint64
		sourceGen uint64
	}
	eventsCh := make(chan ffEvent, 8)
	var sender *AudioSender
	var err error
	sender, err = NewAudioSender(st, SenderOptions{
		GuildID:       555,
		FrameInterval: 5 * time.Millisecond,
		OnFirstFrame: func(guildID snowflake.ID, trackID uint64, sourceGen uint64) {
			// Verify callback runs outside AudioSender locks by calling a locking method.
			_ = sender.Err()
			eventsCh <- ffEvent{guildID: guildID, trackID: trackID, sourceGen: sourceGen}
		},
	})
	if err != nil {
		t.Fatalf("NewAudioSender() error: %v", err)
	}
	if err := sender.Start(); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer func() {
		_ = sender.Close(context.Background())
		_ = sender.WaitClosed(context.Background())
	}()
	if err := sender.ResumeTransport(); err != nil {
		t.Fatalf("ResumeTransport() error: %v", err)
	}

	// 1. Source with SourceGen() fires OnFirstFrame once after first successful WriteOpusEpoch.
	src1 := &genTestSource{
		TrackSource: &fakeTrackSource{frames: [][]byte{{0x01}, {0x02}, {0x03}}},
		gen:         42,
	}
	if err := sender.SetSourceWithID(context.Background(), 101, src1); err != nil {
		t.Fatalf("SetSourceWithID(101) error: %v", err)
	}
	select {
	case ev := <-eventsCh:
		if ev.guildID != 555 || ev.trackID != 101 || ev.sourceGen != 42 {
			t.Fatalf("first OnFirstFrame = %+v, want {555, 101, 42}", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first OnFirstFrame")
	}

	// 2. Replacing with a new source resets firstFrameLogged and fires once for the new source.
	src2 := &fakeTrackSource{frames: [][]byte{{0x04}, {0x05}}}
	if err := sender.SetSourceWithID(context.Background(), 102, src2); err != nil {
		t.Fatalf("SetSourceWithID(102) error: %v", err)
	}
	select {
	case ev := <-eventsCh:
		if ev.guildID != 555 || ev.trackID != 102 || ev.sourceGen == 0 || ev.sourceGen == 42 {
			t.Fatalf("second OnFirstFrame = %+v, want trackID=102 and non-zero fallback sourceGen", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for second OnFirstFrame")
	}
	time.Sleep(30 * time.Millisecond)
	select {
	case extra := <-eventsCh:
		t.Fatalf("unexpected duplicate/silence OnFirstFrame: %+v", extra)
	default:
	}
}
