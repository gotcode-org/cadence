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
	guildID int64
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
			rec.guildID = a.Value.Int64()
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
