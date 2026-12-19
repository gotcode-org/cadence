package dave

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/disgoorg/godave"
	davesession "github.com/thomas-vilte/dave-go/session"
)

type fakeCallbacks struct{}

func (fakeCallbacks) SendMLSKeyPackage([]byte) error        { return nil }
func (fakeCallbacks) SendMLSCommitWelcome([]byte) error     { return nil }
func (fakeCallbacks) SendReadyForTransition(uint16) error   { return nil }
func (fakeCallbacks) SendInvalidCommitWelcome(uint16) error { return nil }

type fakeInspectableSession struct {
	godave.Session
	ready      bool
	state      davesession.State
	stats      davesession.Stats
	code       string
	codeErr    error
	waitDur    time.Duration
	waitErr    error
	closeCalls atomic.Int32
	exitCh     chan struct{}
}

func (f *fakeInspectableSession) Ready() bool { return f.ready }

func (f *fakeInspectableSession) State() davesession.State { return f.state }

func (f *fakeInspectableSession) Stats() davesession.Stats { return f.stats }

func (f *fakeInspectableSession) EpochAuthenticatorCode(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return f.code, f.codeErr
}

func (f *fakeInspectableSession) WaitReady(ctx context.Context) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return f.waitDur, f.waitErr
}

func (f *fakeInspectableSession) Close() error {
	f.closeCalls.Add(1)
	return nil
}

func (f *fakeInspectableSession) WaitShutdown(ctx context.Context) error {
	select {
	case <-f.exitCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type fakeShutdownWaiter struct {
	godave.Session
	closeStarted chan struct{}
	closeOnce    sync.Once
	waitEntered  chan struct{}
	waitOnce     sync.Once
	allowExit    chan struct{}
	closeCalls   atomic.Int32
}

func newFakeShutdownWaiter() *fakeShutdownWaiter {
	return &fakeShutdownWaiter{
		closeStarted: make(chan struct{}),
		waitEntered:  make(chan struct{}),
		allowExit:    make(chan struct{}),
	}
}

func (w *fakeShutdownWaiter) Close() error {
	w.closeCalls.Add(1)
	w.closeOnce.Do(func() { close(w.closeStarted) })
	return nil
}

func (w *fakeShutdownWaiter) WaitShutdown(ctx context.Context) error {
	w.waitOnce.Do(func() { close(w.waitEntered) })
	select {
	case <-w.allowExit:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestNewFactoryProviderSelection(t *testing.T) {
	fDefault, err := NewFactory(FactoryOptions{})
	if err != nil {
		t.Fatalf("default NewFactory error: %v", err)
	}
	if fDefault.Provider() != ProviderDAVEGo {
		t.Fatalf("default Provider() = %q, want %q", fDefault.Provider(), ProviderDAVEGo)
	}

	fExplicit, err := NewFactory(FactoryOptions{Provider: " DAVEGO "})
	if err != nil {
		t.Fatalf("explicit davego NewFactory error: %v", err)
	}
	if fExplicit.Provider() != ProviderDAVEGo {
		t.Fatalf("explicit Provider() = %q, want %q", fExplicit.Provider(), ProviderDAVEGo)
	}

	if _, err := NewFactory(FactoryOptions{Provider: ProviderNoop}); !errors.Is(err, ErrNoopForbidden) {
		t.Fatalf("noop NewFactory = %v, want ErrNoopForbidden", err)
	}
	if _, err := NewFactory(FactoryOptions{Provider: ProviderLibDAVE}); !errors.Is(err, ErrLibDAVEDeferred) {
		t.Fatalf("libdave NewFactory = %v, want ErrLibDAVEDeferred", err)
	}
	if _, err := NewFactory(FactoryOptions{Provider: "unknown"}); !errors.Is(err, ErrUnsupportedProvider) {
		t.Fatalf("unknown NewFactory = %v, want ErrUnsupportedProvider", err)
	}
	if _, err := NewFactory(FactoryOptions{RecoveryTimeout: -time.Second}); !errors.Is(err, ErrInvalidRecoveryTimeout) {
		t.Fatalf("negative RecoveryTimeout = %v, want ErrInvalidRecoveryTimeout", err)
	}
}

func TestFactoryHookAndKeyFreeInspection(t *testing.T) {
	var hooked atomic.Value
	f, err := NewFactory(FactoryOptions{
		OnSessionCreated: func(h SessionHandle) {
			if _, exposesRaw := any(h).(*davesession.Session); exposesRaw {
				t.Errorf("SessionHandle unexpectedly exposed *davesession.Session")
			}
			hooked.Store(h)
		},
	})
	if err != nil {
		t.Fatalf("NewFactory: %v", err)
	}
	defer func() {
		if err := f.WaitAllShutdown(context.Background()); err != nil {
			t.Fatalf("WaitAllShutdown: %v", err)
		}
	}()

	createFn := f.CreateFunc()
	// Deliberately pass a nil logger from DisGo side; factory must still apply its own logger.
	sess := createFn(nil, godave.UserID("123456"), fakeCallbacks{})
	if sess == nil {
		t.Fatalf("CreateFunc returned nil session")
	}
	if f.TrackedCount() != 1 {
		t.Fatalf("TrackedCount = %d, want 1", f.TrackedCount())
	}

	rawHandle := hooked.Load()
	if rawHandle == nil {
		t.Fatalf("OnSessionCreated hook was not invoked")
	}
	handle := rawHandle.(SessionHandle)

	snap, ok := Inspect(sess)
	if !ok {
		t.Fatalf("Inspect(dave-go session) returned ok=false")
	}
	if snap.ProtocolReady || snap.E2EEActive || snap.EpochID != 0 {
		t.Fatalf("unexpected initial snapshot: %+v", snap)
	}
	if handleSnap := handle.Snapshot(); handleSnap != snap {
		t.Fatalf("handle.Snapshot() = %+v, want %+v", handleSnap, snap)
	}

	// Negotiating protocol version 0 makes godave Ready() true (transport-only),
	// while E2EEActive MUST remain false.
	sess.OnSelectProtocolAck(0)
	v0Snap, ok := Inspect(sess)
	if !ok {
		t.Fatalf("Inspect after OnSelectProtocolAck(0) failed")
	}
	if !v0Snap.ProtocolReady {
		t.Fatalf("expected ProtocolReady=true on v0 transport-only")
	}
	if v0Snap.E2EEActive {
		t.Fatalf("expected E2EEActive=false on v0 transport-only, got true (%+v)", v0Snap)
	}

	// Switching to protocol version 1 without an active epoch keeps both false.
	sess.OnSelectProtocolAck(1)
	v1InitSnap, ok := Inspect(sess)
	if !ok {
		t.Fatalf("Inspect after OnSelectProtocolAck(1) failed")
	}
	if v1InitSnap.ProtocolReady || v1InitSnap.E2EEActive || v1InitSnap.ProtocolVersion != 1 {
		t.Fatalf("unexpected v1 pre-epoch snapshot: %+v", v1InitSnap)
	}

	// Inspecting nil or noop session returns false.
	if _, ok := Inspect(nil); ok {
		t.Fatalf("Inspect(nil) expected ok=false")
	}
	noopSess := godave.NewNoopSession(slog.New(slog.DiscardHandler), godave.UserID("123"), fakeCallbacks{})
	if _, ok := Inspect(noopSess); ok {
		t.Fatalf("Inspect(noopSession) expected ok=false")
	}

	// Verify E2EEActive requires ProtocolVersion >= 1 and State.Ready, while preserving EpochID independently.
	baseFake := func(pv uint16, ready bool, epoch uint64) Snapshot {
		s, ok := Inspect(&fakeInspectableSession{
			ready: ready,
			state: davesession.State{
				ProtocolVersion: pv,
				Ready:           ready,
				EpochID:         epoch,
				DegradedSince:   time.Unix(100, 0),
			},
			stats: davesession.Stats{CommitsProcessed: 2, TransitionWindows: 1},
		})
		if !ok {
			t.Fatalf("Inspect(fake) returned ok=false")
		}
		return s
	}
	if got := baseFake(0, true, 1); got.E2EEActive {
		t.Fatalf("E2EEActive should be false when ProtocolVersion==0: %+v", got)
	}
	if got := baseFake(1, false, 1); got.E2EEActive {
		t.Fatalf("E2EEActive should be false when State.Ready==false: %+v", got)
	}
	if got := baseFake(1, true, 0); !got.E2EEActive || got.EpochID != 0 {
		t.Fatalf("E2EEActive should be true on active sole-member epoch 0 with EpochID==0 preserved: %+v", got)
	}
	if got := baseFake(1, true, 3); !got.E2EEActive || got.EpochID != 3 || !got.Degraded || got.Stats.CommitsProcessed != 2 || got.Stats.TransitionWindows != 1 {
		t.Fatalf("expected active E2EE snapshot with copied stats, got %+v", got)
	}
}

func buildTestExternalSenderPackage(t *testing.T) []byte {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	ecdhPub, err := priv.PublicKey.ECDH()
	if err != nil {
		t.Fatalf("ECDH public key: %v", err)
	}
	pubBytes := ecdhPub.Bytes()
	// 2-byte RFC 9000 varint length prefix matching mls-go's readTLSVectorLength,
	// followed by public key bytes and BasicCredential(1) wire encoding.
	var out []byte
	out = append(out, byte(0x40|(len(pubBytes)>>8)), byte(len(pubBytes)))
	out = append(out, pubBytes...)
	out = append(out, 0x00, 0x01, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01)
	return out
}

func TestSoleMemberEpoch0E2EEActiveAndMultiPartyEpochCheck(t *testing.T) {
	f, err := NewFactory(FactoryOptions{})
	if err != nil {
		t.Fatalf("NewFactory: %v", err)
	}
	defer func() {
		if err := f.WaitAllShutdown(context.Background()); err != nil {
			t.Fatalf("WaitAllShutdown: %v", err)
		}
	}()

	sess := f.CreateFunc()(nil, godave.UserID("123456789"), fakeCallbacks{})
	sess.SetChannelID(987654321)
	const ssrc = 42
	sess.AssignSsrcToCodec(ssrc, godave.CodecOpus)

	// Protocol v1 selected, before external sender / transition: not ready and not E2EE active.
	sess.OnSelectProtocolAck(1)
	preSnap, ok := Inspect(sess)
	if !ok {
		t.Fatalf("Inspect pre-epoch returned ok=false")
	}
	if preSnap.ProtocolReady || preSnap.E2EEActive || preSnap.ProtocolVersion != 1 {
		t.Fatalf("expected ProtocolReady=false E2EEActive=false pre-epoch, got %+v", preSnap)
	}

	// Sole-member reset flow: external sender package + prepare_transition(0, 1).
	sess.OnDaveMLSExternalSenderPackage(buildTestExternalSenderPackage(t))
	sess.OnDavePrepareTransition(0, 1)

	soleSnap, ok := Inspect(sess)
	if !ok {
		t.Fatalf("Inspect sole-member returned ok=false")
	}
	if !soleSnap.ProtocolReady || !soleSnap.E2EEActive || soleSnap.ProtocolVersion != 1 || soleSnap.EpochID != 0 {
		t.Fatalf("expected sole-member ProtocolReady=true E2EEActive=true EpochID=0, got %+v", soleSnap)
	}

	if _, err := WaitReady(context.Background(), sess); err != nil {
		t.Fatalf("WaitReady sole-member error: %v", err)
	}
	code, err := EpochCode(context.Background(), sess)
	if err != nil || len(code) == 0 {
		t.Fatalf("EpochCode sole-member = (%q, %v), want non-empty code", code, err)
	}

	// Encrypting a frame must use real E2EE rather than passthrough.
	plain := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
	dst := make([]byte, sess.MaxEncryptedFrameSize(len(plain)))
	n, err := sess.Encrypt(ssrc, plain, dst)
	if err != nil {
		t.Fatalf("sess.Encrypt sole-member error: %v", err)
	}
	if n <= len(plain) {
		t.Fatalf("expected encrypted DAVE frame larger than plaintext (%d), got %d", len(plain), n)
	}
	afterEnc, ok := Inspect(sess)
	if !ok {
		t.Fatalf("Inspect after Encrypt returned ok=false")
	}
	if afterEnc.Stats.PassthroughFrames != 0 || afterEnc.Stats.EncryptFailures != 0 {
		t.Fatalf("expected 0 passthrough and 0 encrypt failures, got %+v", afterEnc.Stats)
	}

	// Protocol v0 transport-only must remain E2EEActive=false even if ProtocolReady=true.
	v0Sess := f.CreateFunc()(nil, godave.UserID("223456789"), fakeCallbacks{})
	v0Sess.OnSelectProtocolAck(0)
	v0Snap, ok := Inspect(v0Sess)
	if !ok || !v0Snap.ProtocolReady || v0Snap.E2EEActive || v0Snap.ProtocolVersion != 0 {
		t.Fatalf("expected v0 ProtocolReady=true E2EEActive=false, got ok=%v %+v", ok, v0Snap)
	}

	// Multi-party snapshots independently preserve EpochID >= 1 for multi-party verification.
	multiSnap, ok := Inspect(&fakeInspectableSession{
		ready: true,
		state: davesession.State{ProtocolVersion: 1, Ready: true, EpochID: 2},
	})
	if !ok || !multiSnap.E2EEActive || multiSnap.EpochID < 1 {
		t.Fatalf("expected multi-party E2EEActive=true EpochID>=1, got %+v", multiSnap)
	}
}

func TestEpochCodeAndWaitReady(t *testing.T) {
	f, err := NewFactory(FactoryOptions{})
	if err != nil {
		t.Fatalf("NewFactory: %v", err)
	}
	defer func() { _ = f.WaitAllShutdown(context.Background()) }()

	sess := f.CreateFunc()(nil, godave.UserID("123456"), fakeCallbacks{})

	if _, err := EpochCode(context.Background(), sess); !errors.Is(err, ErrNoActiveEpoch) {
		t.Fatalf("EpochCode with no epoch = %v, want ErrNoActiveEpoch", err)
	}

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := EpochCode(canceledCtx, sess); !errors.Is(err, context.Canceled) {
		t.Fatalf("EpochCode(canceledCtx) = %v, want context.Canceled", err)
	}

	noopSess := godave.NewNoopSession(slog.New(slog.DiscardHandler), godave.UserID("123"), fakeCallbacks{})
	if _, err := EpochCode(context.Background(), noopSess); !errors.Is(err, ErrNotInspectable) {
		t.Fatalf("EpochCode(noop) = %v, want ErrNotInspectable", err)
	}
	if _, err := EpochCode(context.Background(), nil); !errors.Is(err, ErrNotInspectable) {
		t.Fatalf("EpochCode(nil) = %v, want ErrNotInspectable", err)
	}

	fake := &fakeInspectableSession{code: "01234 56789 01234 56789 01234 56789", waitDur: 25 * time.Millisecond}
	code, err := EpochCode(context.Background(), fake)
	if err != nil || code != fake.code {
		t.Fatalf("EpochCode(fake) = (%q, %v), want %q", code, err, fake.code)
	}
	dur, err := WaitReady(context.Background(), fake)
	if err != nil || dur != 25*time.Millisecond {
		t.Fatalf("WaitReady(fake) = (%s, %v)", dur, err)
	}

	// WaitReady on real session honors ctx cancellation when no epoch activates.
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortCancel()
	if _, err := WaitReady(shortCtx, sess); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitReady(shortCtx) = %v, want context.DeadlineExceeded", err)
	}
	if _, err := WaitReady(context.Background(), noopSess); !errors.Is(err, ErrNotInspectable) {
		t.Fatalf("WaitReady(noop) = %v, want ErrNotInspectable", err)
	}
}

func TestConcurrentInspectDuringTransitionsAndClose(t *testing.T) {
	f, err := NewFactory(FactoryOptions{})
	if err != nil {
		t.Fatalf("NewFactory: %v", err)
	}
	sess := f.CreateFunc()(nil, godave.UserID("777"), fakeCallbacks{})
	sess.SetChannelID(888)

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				_, _ = Inspect(sess)
				_, _ = EpochCode(context.Background(), sess)
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		sess.OnSelectProtocolAck(1)
		sess.AddUser(godave.UserID("999"))
		sess.OnDavePrepareEpoch(1, 1)
		sess.OnDavePrepareTransition(1, 0)
		sess.OnDaveExecuteTransition(1)
		_ = sess.Close()
	}()

	wg.Wait()
	if err := f.WaitAllShutdown(context.Background()); err != nil {
		t.Fatalf("WaitAllShutdown: %v", err)
	}
}

func TestFactoryLoggerClampingAndRedaction(t *testing.T) {
	var buf bytes.Buffer
	secret := "TEST_BOT_TOKEN_DO_NOT_LEAK"
	base := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	f, err := NewFactory(FactoryOptions{
		Logger:       base,
		SecretValues: []string{secret},
	})
	if err != nil {
		t.Fatalf("NewFactory: %v", err)
	}
	defer func() { _ = f.WaitAllShutdown(context.Background()) }()

	logger := f.Logger()
	if logger.Enabled(context.Background(), slog.LevelDebug) {
		t.Fatalf("expected factory DAVE logger to refuse Debug level")
	}
	logger.Debug("debug payload must not appear", "token", secret)
	if buf.Len() != 0 {
		t.Fatalf("expected empty buffer after Debug log, got %s", buf.String())
	}

	logger.Info("dave event with secrets",
		"secret_key", "rawkeybytes",
		"data", `{"token":"abc"}`,
		"note", "leaked "+secret,
		"epoch_id", 3,
	)

	// Pass an unredacted Debug logger as DisGo's parameter to verify CreateFunc overrides it
	// with the clamped redacted factory logger.
	var decoyBuf bytes.Buffer
	decoyLogger := slog.New(slog.NewJSONHandler(&decoyBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	sess := f.CreateFunc()(decoyLogger, godave.UserID("42"), fakeCallbacks{})
	// Triggers Debug("OnDaveExecuteTransition") in dave-go and Info("session entering degraded state") on prepare_epoch.
	sess.OnSelectProtocolAck(1)
	sess.OnDavePrepareEpoch(1, 1)

	if decoyBuf.Len() != 0 {
		t.Fatalf("dave-go session wrote to DisGo decoy logger instead of factory redacted logger: %s", decoyBuf.String())
	}
	out := buf.String()
	if strings.Contains(out, secret) || strings.Contains(out, "rawkeybytes") {
		t.Fatalf("redaction failed in DAVE logs: %s", out)
	}
	if strings.Contains(out, "OnDaveExecuteTransition") || strings.Contains(out, "frame encrypted") {
		t.Fatalf("debug message leaked into DAVE logs: %s", out)
	}
	if !strings.Contains(out, `"epoch_id":3`) {
		t.Fatalf("expected safe field epoch_id preserved, got: %s", out)
	}
}

func TestWaitAllShutdownConcurrencyBoundsAndIdempotency(t *testing.T) {
	f, err := NewFactory(FactoryOptions{})
	if err != nil {
		t.Fatalf("NewFactory: %v", err)
	}

	w := newFakeShutdownWaiter()
	if !f.trackForTest(w) {
		t.Fatalf("expected trackForTest to succeed before WaitAllShutdown")
	}
	if f.TrackedCount() != 1 {
		t.Fatalf("TrackedCount = %d, want 1", f.TrackedCount())
	}

	// Bounded WaitAllShutdown respects deadline when watchdog does not exit immediately.
	shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := f.WaitAllShutdown(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitAllShutdown(shortCtx) = %v, want context.DeadlineExceeded", err)
	}
	if w.closeCalls.Load() != 1 {
		t.Fatalf("CloseCalls = %d, want 1", w.closeCalls.Load())
	}
	if f.TrackedCount() != 1 {
		t.Fatalf("expected unfinished waiter to remain tracked, got %d", f.TrackedCount())
	}

	// Late session created after WaitAllShutdown began cannot remain tracked and is closed immediately.
	late := newFakeShutdownWaiter()
	if f.trackForTest(late) {
		t.Fatalf("expected late trackForTest after WaitAllShutdown to return false")
	}
	if late.closeCalls.Load() != 1 {
		t.Fatalf("expected late waiter to be closed immediately")
	}
	lateReal := f.CreateFunc()(nil, godave.UserID("99"), fakeCallbacks{})
	if lateReal == nil {
		t.Fatalf("CreateFunc returned nil")
	}
	if f.TrackedCount() != 1 {
		t.Fatalf("expected late real session not to be tracked, got TrackedCount=%d", f.TrackedCount())
	}

	// Reset waitEntered to observe the second WaitAllShutdown reaching WaitShutdown deterministically.
	w.waitOnce = sync.Once{}
	w.waitEntered = make(chan struct{})

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- f.WaitAllShutdown(context.Background())
	}()

	select {
	case <-w.waitEntered:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for WaitAllShutdown to enter WaitShutdown")
	}

	select {
	case err := <-secondDone:
		t.Fatalf("WaitAllShutdown returned early while allowExit still open: %v", err)
	default:
	}

	close(w.allowExit)
	if err := <-secondDone; err != nil {
		t.Fatalf("WaitAllShutdown after release: %v", err)
	}
	if f.TrackedCount() != 0 {
		t.Fatalf("TrackedCount after shutdown = %d, want 0", f.TrackedCount())
	}

	// Repeated WaitAllShutdown is idempotent and returns nil.
	if err := f.WaitAllShutdown(context.Background()); err != nil {
		t.Fatalf("repeated WaitAllShutdown = %v, want nil", err)
	}
}

type fakeWaiterOnlySession struct {
	godave.Session
}

func TestFactoryCloseSession(t *testing.T) {
	t.Run("successful close prunes only target session and is idempotent", func(t *testing.T) {
		f, err := NewFactory(FactoryOptions{})
		if err != nil {
			t.Fatalf("NewFactory: %v", err)
		}
		defer func() {
			if err := f.WaitAllShutdown(context.Background()); err != nil {
				t.Fatalf("WaitAllShutdown: %v", err)
			}
		}()

		sess1 := f.CreateFunc()(nil, godave.UserID("1"), fakeCallbacks{})
		sess2 := f.CreateFunc()(nil, godave.UserID("2"), fakeCallbacks{})
		if f.TrackedCount() != 2 {
			t.Fatalf("TrackedCount = %d, want 2", f.TrackedCount())
		}

		if err := f.CloseSession(context.Background(), sess1); err != nil {
			t.Fatalf("CloseSession(sess1) error: %v", err)
		}
		if f.TrackedCount() != 1 {
			t.Fatalf("TrackedCount after closing sess1 = %d, want 1", f.TrackedCount())
		}

		// Idempotent repeated close on sess1 must not disturb sess2.
		if err := f.CloseSession(context.Background(), sess1); err != nil {
			t.Fatalf("repeated CloseSession(sess1) error: %v", err)
		}
		if f.TrackedCount() != 1 {
			t.Fatalf("TrackedCount after repeated CloseSession(sess1) = %d, want 1", f.TrackedCount())
		}

		if err := f.CloseSession(context.Background(), sess2); err != nil {
			t.Fatalf("CloseSession(sess2) error: %v", err)
		}
		if f.TrackedCount() != 0 {
			t.Fatalf("TrackedCount after closing sess2 = %d, want 0", f.TrackedCount())
		}
	})

	t.Run("timeout retains tracking until subsequent CloseSession succeeds", func(t *testing.T) {
		f, err := NewFactory(FactoryOptions{})
		if err != nil {
			t.Fatalf("NewFactory: %v", err)
		}

		w := newFakeShutdownWaiter()
		other := newFakeShutdownWaiter()
		close(other.allowExit)
		if !f.trackForTest(w) || !f.trackForTest(other) {
			t.Fatalf("expected trackForTest to succeed")
		}

		shortCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		if err := f.CloseSession(shortCtx, w); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("CloseSession(shortCtx) = %v, want context.DeadlineExceeded", err)
		}
		if w.closeCalls.Load() != 1 || f.TrackedCount() != 2 {
			t.Fatalf("after timeout: closeCalls=%d tracked=%d, want 1/2", w.closeCalls.Load(), f.TrackedCount())
		}

		done := make(chan error, 1)
		go func() {
			done <- f.CloseSession(context.Background(), w)
		}()
		select {
		case <-w.closeStarted:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for retry CloseSession")
		}
		close(w.allowExit)
		if err := <-done; err != nil {
			t.Fatalf("retry CloseSession error: %v", err)
		}
		if f.TrackedCount() != 1 {
			t.Fatalf("TrackedCount after retry CloseSession = %d, want 1 (other still tracked)", f.TrackedCount())
		}

		if err := f.WaitAllShutdown(context.Background()); err != nil {
			t.Fatalf("WaitAllShutdown error: %v", err)
		}
		if f.TrackedCount() != 0 {
			t.Fatalf("TrackedCount after WaitAllShutdown = %d, want 0", f.TrackedCount())
		}
	})

	t.Run("nil, unsupported, and unknown sessions", func(t *testing.T) {
		f, err := NewFactory(FactoryOptions{})
		if err != nil {
			t.Fatalf("NewFactory: %v", err)
		}

		tracked := newFakeShutdownWaiter()
		close(tracked.allowExit)
		if !f.trackForTest(tracked) {
			t.Fatalf("trackForTest(tracked) failed")
		}

		if err := f.CloseSession(context.Background(), nil); !errors.Is(err, ErrNilSession) {
			t.Fatalf("CloseSession(nil) = %v, want ErrNilSession", err)
		}

		noopSess := godave.NewNoopSession(slog.New(slog.DiscardHandler), godave.UserID("123"), fakeCallbacks{})
		if err := f.CloseSession(context.Background(), noopSess); !errors.Is(err, ErrShutdownNotSupported) {
			t.Fatalf("CloseSession(noop) = %v, want ErrShutdownNotSupported", err)
		}
		if err := f.CloseSession(context.Background(), &fakeWaiterOnlySession{Session: noopSess}); !errors.Is(err, ErrShutdownNotSupported) {
			t.Fatalf("CloseSession(wrapper without WaitShutdown) = %v, want ErrShutdownNotSupported", err)
		}

		untracked := newFakeShutdownWaiter()
		close(untracked.allowExit)
		if err := f.CloseSession(context.Background(), untracked); err != nil {
			t.Fatalf("CloseSession(untracked waiter) = %v, want nil", err)
		}
		if untracked.closeCalls.Load() != 1 {
			t.Fatalf("untracked waiter Close() calls = %d, want 1", untracked.closeCalls.Load())
		}
		if f.TrackedCount() != 1 {
			t.Fatalf("unrelated tracked session lost: TrackedCount=%d, want 1", f.TrackedCount())
		}

		if err := f.WaitAllShutdown(context.Background()); err != nil {
			t.Fatalf("WaitAllShutdown: %v", err)
		}
		if f.TrackedCount() != 0 {
			t.Fatalf("TrackedCount after WaitAllShutdown = %d, want 0", f.TrackedCount())
		}
	})

	t.Run("concurrent CloseSession, WaitAllShutdown, and CreateFunc", func(t *testing.T) {
		f, err := NewFactory(FactoryOptions{})
		if err != nil {
			t.Fatalf("NewFactory: %v", err)
		}

		w2 := newFakeShutdownWaiter()
		if !f.trackForTest(w2) {
			t.Fatalf("trackForTest(w2) failed")
		}

		const closeCallers = 3
		startGate := make(chan struct{})
		closeErrs := make([]chan error, closeCallers)
		for i := range closeCallers {
			ch := make(chan error, 1)
			closeErrs[i] = ch
			go func() {
				<-startGate
				ch <- f.CloseSession(context.Background(), w2)
			}()
		}

		shutErr := make(chan error, 1)
		go func() {
			<-startGate
			shutErr <- f.WaitAllShutdown(context.Background())
		}()

		createCh := make(chan godave.Session, 1)
		go func() {
			<-startGate
			createCh <- f.CreateFunc()(nil, godave.UserID("55"), fakeCallbacks{})
		}()

		close(startGate)
		select {
		case <-w2.waitEntered:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for w2.WaitShutdown")
		}
		close(w2.allowExit)

		for i, ch := range closeErrs {
			if err := <-ch; err != nil {
				t.Fatalf("concurrent CloseSession #%d = %v", i, err)
			}
		}
		if err := <-shutErr; err != nil {
			t.Fatalf("concurrent WaitAllShutdown = %v", err)
		}
		created := <-createCh
		if err := f.WaitAllShutdown(context.Background()); err != nil {
			t.Fatalf("post-create WaitAllShutdown = %v", err)
		}
		if created == nil {
			t.Fatalf("CreateFunc returned nil")
		}
		if f.TrackedCount() != 0 {
			t.Fatalf("TrackedCount after concurrent shutdown = %d, want 0", f.TrackedCount())
		}
	})
}
