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
	"fmt"
	"sync"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"
)

// DefaultWriteTimeout bounds individual DisGo UDP Opus writes.
const DefaultWriteTimeout = 100 * time.Millisecond

var (
	// ErrNilTransport indicates that a nil Transport was supplied.
	ErrNilTransport = errors.New("voice: transport is nil")
	// ErrNilConn indicates that a nil DisGo voice.Conn was supplied.
	ErrNilConn = errors.New("voice: disgo voice conn is nil")
	// ErrTransportDetached indicates that no transport is currently attached.
	ErrTransportDetached = errors.New("voice: transport detached")
	// ErrTransportDetaching indicates that a previous transport is still draining in-flight writes.
	ErrTransportDetaching = errors.New("voice: transport detaching")
	// ErrTransportAlreadyAttached indicates that Attach was called while a transport is already attached.
	ErrTransportAlreadyAttached = errors.New("voice: transport already attached")
	// ErrTransportClosed indicates that the SwitchableTransport was permanently closed.
	ErrTransportClosed = errors.New("voice: transport closed")
	// ErrStaleTransportEpoch indicates that a write targeted an outdated transport epoch.
	ErrStaleTransportEpoch = errors.New("voice: stale transport epoch")
	// ErrDetachTimeout indicates that Detach or Close expired while in-flight transport writes remained.
	ErrDetachTimeout = errors.New("voice: transport detach timed out")
	// ErrTransportDrainTimeout indicates that WaitDrained expired while in-flight writes remained.
	ErrTransportDrainTimeout = errors.New("voice: transport drain timed out")
)

// ======================================================================================
// Transport & DisGoTransport
// ======================================================================================
// Transport abstracts the DisGo voice connection operations used by AudioSender.
type Transport interface {
	DAVEReady() bool
	SetSpeaking(ctx context.Context, flags disgovoice.SpeakingFlags) error
	WriteOpus(ctx context.Context, frame []byte) error
}

// DisGoTransport adapts a DisGo voice.Conn to Transport with bounded UDP write deadlines.
type DisGoTransport struct {
	conn         disgovoice.Conn
	writeTimeout time.Duration
}

var _ Transport = (*DisGoTransport)(nil)

// NewDisGoTransport wraps conn with writeTimeout for UDP packet writes.
func NewDisGoTransport(conn disgovoice.Conn, writeTimeout time.Duration) (*DisGoTransport, error) {
	if conn == nil {
		return nil, ErrNilConn
	}
	if writeTimeout < 0 {
		return nil, fmt.Errorf("%w: write timeout %s", ErrInvalidTimeout, writeTimeout)
	}
	if writeTimeout == 0 {
		writeTimeout = DefaultWriteTimeout
	}
	return &DisGoTransport{
		conn:         conn,
		writeTimeout: writeTimeout,
	}, nil
}

// DAVEReady reports whether the DisGo connection's DAVE session is ready to send frames.
func (t *DisGoTransport) DAVEReady() bool {
	if t == nil || t.conn == nil {
		return false
	}
	sess := t.conn.DAVE()
	return sess != nil && sess.Ready()
}

// SetSpeaking updates Discord speaking flags on the DisGo voice gateway.
func (t *DisGoTransport) SetSpeaking(ctx context.Context, flags disgovoice.SpeakingFlags) error {
	if t == nil || t.conn == nil {
		return ErrTransportDetached
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return t.conn.SetSpeaking(ctx, flags)
}

// WriteOpus writes one Opus packet to the DisGo voice UDP connection within ctx / writeTimeout.
func (t *DisGoTransport) WriteOpus(ctx context.Context, frame []byte) error {
	if t == nil || t.conn == nil {
		return ErrTransportDetached
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	udp := t.conn.UDP()
	if udp == nil {
		return ErrTransportDetached
	}

	deadline := time.Now().Add(t.writeTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := udp.SetWriteDeadline(deadline); err != nil {
		return err
	}
	_, err := udp.Write(frame)
	_ = udp.SetWriteDeadline(time.Time{})
	return err
}

// ======================================================================================
// SwitchableTransport
// ======================================================================================
// SwitchableTransport multiplexes an AudioSender onto replaceable Transport instances
// with epoch isolation and bounded in-flight draining.
type SwitchableTransport struct {
	mu        sync.Mutex
	slot      Transport
	epoch     uint64
	inflight  int
	detaching bool
	closed    bool
	drainCh   chan struct{}
}

// NewSwitchableTransport constructs an unattached SwitchableTransport.
func NewSwitchableTransport() *SwitchableTransport {
	return &SwitchableTransport{}
}

// Epoch returns the current transport attachment epoch.
func (t *SwitchableTransport) Epoch() uint64 {
	t.mu.Lock()
	ep := t.epoch
	t.mu.Unlock()
	return ep
}

// Draining reports whether a Detach is still waiting for in-flight operations to exit.
func (t *SwitchableTransport) Draining() bool {
	t.mu.Lock()
	draining := t.detaching || t.inflight > 0
	t.mu.Unlock()
	return draining
}

// Attach installs tr into the transport slot and increments the transport epoch.
// Attach rejects calls while an old transport is still detaching or draining.
func (t *SwitchableTransport) Attach(tr Transport) error {
	if tr == nil {
		return ErrNilTransport
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrTransportClosed
	}
	if t.detaching || t.inflight > 0 {
		return ErrTransportDetaching
	}
	if t.slot != nil {
		return ErrTransportAlreadyAttached
	}
	t.epoch++
	t.slot = tr
	return nil
}

// Detach immediately rejects new operations, clears the slot so the old transport
// can never become writable again, and waits for in-flight operations within ctx.
// If ctx expires while in-flight operations remain, detaching stays true until the
// last in-flight operation exits.
func (t *SwitchableTransport) Detach(ctx context.Context) (Transport, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, ErrTransportClosed
	}
	old := t.slot
	t.slot = nil
	if t.inflight == 0 {
		t.detaching = false
		t.mu.Unlock()
		return old, nil
	}
	t.detaching = true
	if t.drainCh == nil {
		t.drainCh = make(chan struct{})
	}
	drainCh := t.drainCh
	t.mu.Unlock()

	select {
	case <-drainCh:
		return old, nil
	case <-ctx.Done():
		return old, errors.Join(ErrDetachTimeout, ctx.Err())
	}
}

// Close permanently closes the SwitchableTransport, clears any attached slot, and
// waits for in-flight operations to drain within ctx.
func (t *SwitchableTransport) Close(ctx context.Context) (Transport, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	t.mu.Lock()
	t.closed = true
	old := t.slot
	t.slot = nil
	if t.inflight == 0 {
		t.detaching = false
		t.mu.Unlock()
		return old, nil
	}
	t.detaching = true
	if t.drainCh == nil {
		t.drainCh = make(chan struct{})
	}
	drainCh := t.drainCh
	t.mu.Unlock()

	select {
	case <-drainCh:
		return old, nil
	case <-ctx.Done():
		return old, errors.Join(ErrDetachTimeout, ctx.Err())
	}
}

// WaitDrained waits until all in-flight transport operations have exited or ctx expires.
func (t *SwitchableTransport) WaitDrained(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	t.mu.Lock()
	if t.inflight == 0 {
		t.mu.Unlock()
		return nil
	}
	if t.drainCh == nil {
		t.drainCh = make(chan struct{})
	}
	drainCh := t.drainCh
	t.mu.Unlock()

	select {
	case <-drainCh:
		return nil
	case <-ctx.Done():
		return errors.Join(ErrTransportDrainTimeout, ctx.Err())
	}
}

// DAVEReady reports whether an attached, non-detaching transport is DAVE-ready.
func (t *SwitchableTransport) DAVEReady() bool {
	tr, _, err := t.beginOp(false, 0)
	if err != nil {
		return false
	}
	defer t.finishOp()
	return tr.DAVEReady()
}

// SetSpeakingEpoch sends speaking flags on the currently attached transport and returns
// the transport epoch used.
func (t *SwitchableTransport) SetSpeakingEpoch(ctx context.Context, flags disgovoice.SpeakingFlags) (uint64, error) {
	tr, epoch, err := t.beginOp(false, 0)
	if err != nil {
		return 0, err
	}
	defer t.finishOp()
	return epoch, tr.SetSpeaking(ctx, flags)
}

// WriteOpusEpoch writes an Opus frame only if the attached transport still matches epoch.
func (t *SwitchableTransport) WriteOpusEpoch(ctx context.Context, epoch uint64, frame []byte) error {
	tr, _, err := t.beginOp(true, epoch)
	if err != nil {
		return err
	}
	defer t.finishOp()
	return tr.WriteOpus(ctx, frame)
}

func (t *SwitchableTransport) beginOp(checkEpoch bool, wantEpoch uint64) (Transport, uint64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, 0, ErrTransportClosed
	}
	if t.detaching {
		return nil, 0, ErrTransportDetached
	}
	if t.slot == nil {
		return nil, 0, ErrTransportDetached
	}
	if checkEpoch && t.epoch != wantEpoch {
		return nil, 0, ErrStaleTransportEpoch
	}
	t.inflight++
	return t.slot, t.epoch, nil
}

func (t *SwitchableTransport) finishOp() {
	t.mu.Lock()
	t.inflight--
	if t.inflight == 0 {
		t.detaching = false
		if t.drainCh != nil {
			close(t.drainCh)
			t.drainCh = nil
		}
	}
	t.mu.Unlock()
}
