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
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
)

type fakeTransport struct {
	mu           sync.Mutex
	daveReady    bool
	speaking     []disgovoice.SpeakingFlags
	frames       [][]byte
	writeFn      func(ctx context.Context, frame []byte) error
	speakFn      func(ctx context.Context, flags disgovoice.SpeakingFlags) error
	writeBlocked atomic.Bool
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{daveReady: true}
}

func (f *fakeTransport) SetDAVEReady(ready bool) {
	f.mu.Lock()
	f.daveReady = ready
	f.mu.Unlock()
}

func (f *fakeTransport) DAVEReady() bool {
	f.mu.Lock()
	r := f.daveReady
	f.mu.Unlock()
	return r
}

func (f *fakeTransport) SetSpeaking(ctx context.Context, flags disgovoice.SpeakingFlags) error {
	f.mu.Lock()
	fn := f.speakFn
	f.speaking = append(f.speaking, flags)
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, flags)
	}
	return nil
}

func (f *fakeTransport) WriteOpus(ctx context.Context, frame []byte) error {
	f.mu.Lock()
	fn := f.writeFn
	f.mu.Unlock()
	if fn != nil {
		if err := fn(ctx, frame); err != nil {
			return err
		}
	}
	cp := append([]byte(nil), frame...)
	f.mu.Lock()
	f.frames = append(f.frames, cp)
	f.mu.Unlock()
	return nil
}

func (f *fakeTransport) SpeakingHistory() []disgovoice.SpeakingFlags {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]disgovoice.SpeakingFlags(nil), f.speaking...)
}

func (f *fakeTransport) Frames() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]byte, len(f.frames))
	for i, fr := range f.frames {
		out[i] = append([]byte(nil), fr...)
	}
	return out
}

// ======================================================================================
// TestSwitchableTransportAttachDetachEpochs
// ======================================================================================
// TestSwitchableTransportAttachDetachEpochs verifies Attach/Detach lifecycle,
// epoch increments, and rejection of stale-epoch writes.
func TestSwitchableTransportAttachDetachEpochs(t *testing.T) {
	st := NewSwitchableTransport()
	if st.DAVEReady() {
		t.Fatal("unattached transport should not be DAVE ready")
	}
	if _, err := st.SetSpeakingEpoch(context.Background(), disgovoice.SpeakingFlagMicrophone); !errors.Is(err, ErrTransportDetached) {
		t.Fatalf("unattached SetSpeakingEpoch = %v, want ErrTransportDetached", err)
	}

	tr1 := newFakeTransport()
	if err := st.Attach(tr1); err != nil {
		t.Fatalf("Attach(tr1) error: %v", err)
	}
	if err := st.Attach(tr1); !errors.Is(err, ErrTransportAlreadyAttached) {
		t.Fatalf("second Attach = %v, want ErrTransportAlreadyAttached", err)
	}

	ep1, err := st.SetSpeakingEpoch(context.Background(), disgovoice.SpeakingFlagMicrophone)
	if err != nil || ep1 != 1 {
		t.Fatalf("SetSpeakingEpoch() = (%d, %v), want (1, nil)", ep1, err)
	}
	if err := st.WriteOpusEpoch(context.Background(), ep1, []byte{1, 2, 3}); err != nil {
		t.Fatalf("WriteOpusEpoch(ep1) error: %v", err)
	}

	detached, err := st.Detach(context.Background())
	if err != nil || detached != tr1 {
		t.Fatalf("Detach() = (%v, %v), want (tr1, nil)", detached, err)
	}
	if err := st.WriteOpusEpoch(context.Background(), ep1, []byte{4, 5}); !errors.Is(err, ErrTransportDetached) {
		t.Fatalf("WriteOpusEpoch(detached) = %v, want ErrTransportDetached", err)
	}

	tr2 := newFakeTransport()
	if err := st.Attach(tr2); err != nil {
		t.Fatalf("Attach(tr2) error: %v", err)
	}
	// Stale ep1 must be rejected even though tr2 is attached.
	if err := st.WriteOpusEpoch(context.Background(), ep1, []byte{6, 7}); !errors.Is(err, ErrStaleTransportEpoch) {
		t.Fatalf("WriteOpusEpoch(stale ep1) = %v, want ErrStaleTransportEpoch", err)
	}
	if err := st.WriteOpusEpoch(context.Background(), st.Epoch(), []byte{8, 9}); err != nil {
		t.Fatalf("WriteOpusEpoch(ep2) error: %v", err)
	}
	if len(tr1.Frames()) != 1 || len(tr2.Frames()) != 1 {
		t.Fatalf("unexpected frame counts: tr1=%d tr2=%d", len(tr1.Frames()), len(tr2.Frames()))
	}
}

// ======================================================================================
// TestSwitchableTransportDetachTimeoutBlocksAttachUntilDrained
// ======================================================================================
// TestSwitchableTransportDetachTimeoutBlocksAttachUntilDrained verifies that a
// timed-out Detach keeps the old transport isolated and blocks replacement Attach
// until the in-flight write finishes.
func TestSwitchableTransportDetachTimeoutBlocksAttachUntilDrained(t *testing.T) {
	st := NewSwitchableTransport()
	writeEntered := make(chan struct{})
	releaseWrite := make(chan struct{})

	tr1 := newFakeTransport()
	tr1.writeFn = func(context.Context, []byte) error {
		close(writeEntered)
		<-releaseWrite
		return nil
	}
	if err := st.Attach(tr1); err != nil {
		t.Fatalf("Attach(tr1) error: %v", err)
	}
	ep1 := st.Epoch()

	writeErr := make(chan error, 1)
	go func() {
		writeErr <- st.WriteOpusEpoch(context.Background(), ep1, []byte{1, 2})
	}()
	<-writeEntered

	detachCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := st.Detach(detachCtx)
	if !errors.Is(err, ErrDetachTimeout) {
		t.Fatalf("Detach(wedged) = %v, want ErrDetachTimeout", err)
	}

	// New writes are rejected and replacement Attach is blocked while inflight > 0.
	if err := st.WriteOpusEpoch(context.Background(), ep1, []byte{3}); !errors.Is(err, ErrTransportDetached) {
		t.Fatalf("WriteOpusEpoch after timed-out Detach = %v, want ErrTransportDetached", err)
	}
	tr2 := newFakeTransport()
	if err := st.Attach(tr2); !errors.Is(err, ErrTransportDetaching) {
		t.Fatalf("Attach while draining = %v, want ErrTransportDetaching", err)
	}

	// Unblock wedged write -> WaitDrained completes and Attach succeeds.
	close(releaseWrite)
	if err := <-writeErr; err != nil {
		t.Fatalf("wedged WriteOpusEpoch error: %v", err)
	}
	if err := st.WaitDrained(context.Background()); err != nil {
		t.Fatalf("WaitDrained() error: %v", err)
	}
	if err := st.Attach(tr2); err != nil {
		t.Fatalf("Attach(tr2) after drain error: %v", err)
	}

	if _, err := st.Close(context.Background()); err != nil {
		t.Fatalf("Close() error: %v", err)
	}
	if err := st.Attach(newFakeTransport()); !errors.Is(err, ErrTransportClosed) {
		t.Fatalf("Attach after Close = %v, want ErrTransportClosed", err)
	}
}
