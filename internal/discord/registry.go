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

package discord

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/disgoorg/disgo/events"
	"github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/internal/audio"
	"gotcode.org/gotcode/cadence/internal/config"
	"gotcode.org/gotcode/cadence/internal/dave"
	"gotcode.org/gotcode/cadence/internal/observe"
	"gotcode.org/gotcode/cadence/internal/voice"
)

var (
	// ErrNoIdentities indicates that BotRegistry was constructed without any identities.
	ErrNoIdentities = errors.New("discord: at least one bot identity is required")
	// ErrDuplicateIdentity indicates duplicate bot identity IDs in RegistryOptions.
	ErrDuplicateIdentity = errors.New("discord: duplicate bot identity id")
	// ErrNoAvailableIdentity indicates every ready bot identity is already occupied in the guild.
	ErrNoAvailableIdentity = errors.New("discord: no available bot identity in guild")
	// ErrRegistryClosed indicates an operation was attempted after BotRegistry.Shutdown began.
	ErrRegistryClosed = errors.New("discord: bot registry closed")
	// ErrReservationLost indicates a pending reservation was released or mismatched before Confirm.
	ErrReservationLost = errors.New("discord: identity reservation lost or mismatched")
)

// ======================================================================================
// IdentitySpec & RegistryOptions
// ======================================================================================
// IdentitySpec describes one Discord bot identity managed by BotRegistry.
type IdentitySpec struct {
	ID               string
	Token            config.Secret
	Gateway          gateway.Gateway
	VoiceConnFactory voice.ConnFactory
}

// RegistryOptions configures a multi-identity BotRegistry.
type RegistryOptions struct {
	Identities              []IdentitySpec
	Version                 string
	Logger                  *slog.Logger
	Metrics                 *observe.Metrics
	Voice                   voice.ManagerOptions
	DAVE                    dave.FactoryOptions
	EmptyChannelGracePeriod time.Duration
	TrackOpenTimeout        time.Duration
	YouTubeTrackOpenTimeout time.Duration
	GuildSettings           GuildSettingsStore
	MediaCatalogue          audio.MediaCatalogueStore
	MediaRootDir            string
	FFmpegPath              string
	FFprobePath             string
	YTDLPPath               string
	ClientFactory           func(ClientOptions) (*Client, error)
	DAVEFactory             func(dave.FactoryOptions) (*dave.Factory, error)
}

// ======================================================================================
// BotIdentity
// ======================================================================================
// BotIdentity pairs a stable user-defined identifier with its independent Discord Client.
type BotIdentity struct {
	ID     string
	Client *Client
}

type allocationEntry struct {
	channelID      snowflake.ID
	confirmed      bool
	cleanupPending bool
}

// ======================================================================================
// IdentityAllocator
// ======================================================================================
// IdentityAllocator coordinates concurrency-safe per-guild, per-channel assignment of
// BotIdentity instances, enforcing at most one voice channel per identity per guild.
type IdentityAllocator struct {
	mu      sync.Mutex
	closed  bool
	byGuild map[snowflake.ID]map[string]allocationEntry
}

// NewIdentityAllocator constructs an open IdentityAllocator.
func NewIdentityAllocator() *IdentityAllocator {
	return &IdentityAllocator{
		byGuild: make(map[snowflake.ID]map[string]allocationEntry),
	}
}

// LookupChannel returns the identity ID currently assigned or reserved for (guildID, channelID).
func (a *IdentityAllocator) LookupChannel(guildID, channelID snowflake.ID) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for id, entry := range a.byGuild[guildID] {
		if !entry.cleanupPending && entry.channelID == channelID {
			return id, true
		}
	}
	return "", false
}

// LookupIdentity returns the channel ID currently assigned or reserved for identityID in guildID.
func (a *IdentityAllocator) LookupIdentity(guildID snowflake.ID, identityID string) (snowflake.ID, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	entry, ok := a.byGuild[guildID][identityID]
	if !ok {
		return 0, false
	}
	return entry.channelID, true
}

// Reserve atomically returns an already-assigned identity for (guildID, channelID) or
// reserves the least-loaded ready identity not currently occupying a channel in guildID.
func (a *IdentityAllocator) Reserve(guildID, channelID snowflake.ID, candidates []*BotIdentity) (identity *BotIdentity, existing bool, err error) {
	return a.ReservePreferring(guildID, channelID, "", candidates)
}

// ReservePreferring behaves like Reserve, preferring preferredID when allocating a new
// identity if it is ready and available in guildID (with lowest-or-equal load).
func (a *IdentityAllocator) ReservePreferring(guildID, channelID snowflake.ID, preferredID string, candidates []*BotIdentity) (identity *BotIdentity, existing bool, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil, false, ErrRegistryClosed
	}

	guildMap := a.byGuild[guildID]
	for id, entry := range guildMap {
		if entry.cleanupPending {
			continue
		}
		if entry.channelID == channelID {
			if !entry.confirmed {
				return nil, false, voice.ErrOperationInProgress
			}
			for _, cand := range candidates {
				if cand.ID == id {
					return cand, true, nil
				}
			}
			return nil, false, ErrNoAvailableIdentity
		}
	}

	var chosen *BotIdentity
	bestLoad := int(^uint(0) >> 1)
	for _, cand := range candidates {
		if cand == nil || cand.Client == nil {
			continue
		}
		if _, busy := guildMap[cand.ID]; busy {
			continue
		}
		if !cand.Client.IsReady() {
			continue
		}
		load := a.identityLoadLocked(cand.ID)
		if chosen == nil || load < bestLoad || (load == bestLoad && preferredID != "" && cand.ID == preferredID) {
			chosen = cand
			bestLoad = load
		}
	}
	if chosen == nil {
		return nil, false, ErrNoAvailableIdentity
	}

	if guildMap == nil {
		guildMap = make(map[string]allocationEntry)
		a.byGuild[guildID] = guildMap
	}
	guildMap[chosen.ID] = allocationEntry{
		channelID: channelID,
		confirmed: false,
	}
	return chosen, false, nil
}

func (a *IdentityAllocator) identityLoadLocked(identityID string) int {
	load := 0
	for _, g := range a.byGuild {
		if _, ok := g[identityID]; ok {
			load++
		}
	}
	return load
}

// Confirm transitions an existing matching reservation for (guildID, identityID) at
// channelID to confirmed. Released or mismatched reservations are never recreated.
func (a *IdentityAllocator) Confirm(guildID, channelID snowflake.ID, identityID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return ErrRegistryClosed
	}
	g := a.byGuild[guildID]
	if g == nil {
		return ErrReservationLost
	}
	entry, ok := g[identityID]
	if !ok || entry.channelID != channelID {
		return ErrReservationLost
	}
	entry.confirmed = true
	g[identityID] = entry
	return nil
}

// Release removes any reservation or active assignment for identityID in guildID.
func (a *IdentityAllocator) Release(guildID snowflake.ID, identityID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	g := a.byGuild[guildID]
	if g == nil {
		return
	}
	delete(g, identityID)
	if len(g) == 0 {
		delete(a.byGuild, guildID)
	}
}

// MarkCleanupPending quarantines identityID in guildID until background session
// and playback cleanup completes and Release is invoked.
func (a *IdentityAllocator) MarkCleanupPending(guildID snowflake.ID, identityID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	g := a.byGuild[guildID]
	if g == nil {
		g = make(map[string]allocationEntry)
		a.byGuild[guildID] = g
	}
	entry := g[identityID]
	entry.channelID = 0
	entry.confirmed = false
	entry.cleanupPending = true
	g[identityID] = entry
}

// Close marks the allocator closed and clears all tracked assignments.
func (a *IdentityAllocator) Close() {
	a.mu.Lock()
	a.closed = true
	clear(a.byGuild)
	a.mu.Unlock()
}

// ======================================================================================
// BotRegistry
// ======================================================================================
// BotRegistry owns multiple independent BotIdentity instances, allocates them across
// guild voice channels, deduplicates gateway commands, and coordinates bounded shutdown.
type BotRegistry struct {
	identities []*BotIdentity
	byID       map[string]*BotIdentity
	allocator  *IdentityAllocator
	router     *CommandRouter
	logger     *slog.Logger
	metrics    *observe.Metrics

	mu           sync.Mutex
	closing      bool
	shutdownDone chan struct{}
	shutdownErr  error
}

// NewBotRegistry constructs and wires one independent Discord Client, DAVE Factory,
// and SessionManager per configured identity.
func NewBotRegistry(opts RegistryOptions) (*BotRegistry, error) {
	if len(opts.Identities) == 0 {
		return nil, ErrNoIdentities
	}

	clientFactory := opts.ClientFactory
	if clientFactory == nil {
		clientFactory = NewClient
	}
	daveFactoryFn := opts.DAVEFactory
	if daveFactoryFn == nil {
		daveFactoryFn = dave.NewFactory
	}

	tokens := make([]string, 0, len(opts.Identities))
	seen := make(map[string]struct{}, len(opts.Identities))

	for _, spec := range opts.Identities {
		id := strings.TrimSpace(spec.ID)
		if id == "" {
			return nil, fmt.Errorf("%w: empty identity id", ErrNoIdentities)
		}
		if _, dup := seen[id]; dup {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateIdentity, id)
		}
		if spec.Token.IsEmpty() {
			return nil, fmt.Errorf("%w: identity %q", ErrEmptyToken, id)
		}
		seen[id] = struct{}{}
		tokens = append(tokens, spec.Token.Value())
	}

	logger := redactLogger(opts.Logger, tokens...)
	reg := &BotRegistry{
		identities: make([]*BotIdentity, 0, len(opts.Identities)),
		byID:       make(map[string]*BotIdentity, len(opts.Identities)),
		allocator:  NewIdentityAllocator(),
		logger:     logger,
		metrics:    opts.Metrics,
	}

	mediaRoot := strings.TrimSpace(opts.MediaRootDir)
	reg.router = newCommandRouter(reg, mediaRoot, opts.FFmpegPath, opts.FFprobePath, opts.Version)
	reg.router.guildSettings = opts.GuildSettings
	reg.router.defaultEmptyChannelGrace = opts.EmptyChannelGracePeriod
	ytResolver := audio.NewYouTubeResolver(audio.YouTubeOptions{YTDLPPath: opts.YTDLPPath})
	reg.router.youtubeResolveStreamFn = ytResolver.ResolveVideoStream
	reg.router.youtubeResolvePlaylistFn = ytResolver.ResolvePlaylist
	if mediaRoot != "" {
		reg.router.mediaIndex = audio.NewMediaIndex(audio.MediaIndexOptions{
			RootDir:   mediaRoot,
			Catalogue: opts.MediaCatalogue,
			Logger:    logger,
			ProbeOpts: audio.ProbeOptions{
				FFprobePath: opts.FFprobePath,
				FFmpegPath:  opts.FFmpegPath,
			},
		})
		reg.router.mediaIndex.Start()
	}

	var guildLock func(snowflake.ID) func()
	if reg.router != nil {
		guildLock = reg.router.locks.Lock
	} else {
		guildLock = newGuildLockTable().Lock
	}

	for _, spec := range opts.Identities {
		id := strings.TrimSpace(spec.ID)
		daveOpts := opts.DAVE
		if daveOpts.Provider == "" {
			daveOpts.Provider = dave.ProviderDAVEGo
		}
		if daveOpts.Logger == nil {
			daveOpts.Logger = logger.With(slog.String("identity_id", id))
		}
		daveFactory, err := daveFactoryFn(daveOpts)
		if err != nil {
			_ = reg.Shutdown(context.Background())
			return nil, fmt.Errorf("create DAVE factory for %q: %w", id, err)
		}

		var (
			cmdFn         func(*Client, *events.GuildMessageCreate)
			interactionFn func(*Client, *events.ApplicationCommandInteractionCreate)
		)
		if reg.router != nil {
			cmdFn = reg.router.HandleMessage
			interactionFn = reg.router.HandleInteraction
		}

		client, err := clientFactory(ClientOptions{
			IdentityID:              id,
			Token:                   spec.Token,
			Logger:                  logger,
			Metrics:                 opts.Metrics,
			DAVE:                    daveFactory,
			Voice:                   opts.Voice,
			Gateway:                 spec.Gateway,
			VoiceConnFactory:        spec.VoiceConnFactory,
			MediaRootDir:            mediaRoot,
			FFmpegPath:              opts.FFmpegPath,
			FFprobePath:             opts.FFprobePath,
			YTDLPPath:               opts.YTDLPPath,
			EmptyChannelGracePeriod: opts.EmptyChannelGracePeriod,
			TrackOpenTimeout:        opts.TrackOpenTimeout,
			YouTubeTrackOpenTimeout: opts.YouTubeTrackOpenTimeout,
			GuildSettings:           opts.GuildSettings,
			GuildLock:               guildLock,
			DisableMetricsCallbacks: true,
			OnExternalDisconnect: func(guildID snowflake.ID) {
				reg.allocator.Release(guildID, id)
			},
			OnExternalDisconnectCleanupPending: func(guildID snowflake.ID) {
				reg.allocator.MarkCleanupPending(guildID, id)
			},
			CommandHandler:     cmdFn,
			InteractionHandler: interactionFn,
		})
		if err != nil {
			_ = daveFactory.WaitAllShutdown(context.Background())
			_ = reg.Shutdown(context.Background())
			return nil, fmt.Errorf("create discord client for %q: %w", id, err)
		}

		bi := &BotIdentity{ID: id, Client: client}
		reg.identities = append(reg.identities, bi)
		reg.byID[id] = bi
	}

	if reg.router != nil {
		logger.Info("discord multi-identity playback commands enabled (!join, !leave, !play, !stop); ensure MESSAGE CONTENT INTENT is enabled",
			slog.Int("identities", len(reg.identities)),
			slog.String("media_root_dir", mediaRoot),
		)
	}

	if opts.Metrics != nil {
		opts.Metrics.SetGatewayStatusChecks(reg.IsReady, reg.Latency)
		opts.Metrics.SetVoiceSessionsCheck(reg.ActiveVoiceSessions)
	}

	return reg, nil
}

// Identities returns a shallow copy of the configured identities in declaration order.
func (r *BotRegistry) Identities() []*BotIdentity {
	out := make([]*BotIdentity, len(r.identities))
	copy(out, r.identities)
	return out
}

// Identity looks up a configured BotIdentity by its stable identifier.
func (r *BotRegistry) Identity(id string) (*BotIdentity, bool) {
	bi, ok := r.byID[id]
	return bi, ok
}

// Allocator returns the shared IdentityAllocator owned by this registry.
func (r *BotRegistry) Allocator() *IdentityAllocator {
	return r.allocator
}

// Open opens all configured Discord gateways concurrently.
func (r *BotRegistry) Open(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, bi := range r.identities {
		wg.Add(1)
		go func(b *BotIdentity) {
			defer wg.Done()
			if err := b.Client.Open(ctx); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("open identity %q: %w", b.ID, err))
				mu.Unlock()
			}
		}(bi)
	}
	wg.Wait()
	return errors.Join(errs...)
}

// WaitReady blocks until all configured identities complete their initial Ready handshake.
func (r *BotRegistry) WaitReady(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, bi := range r.identities {
		wg.Add(1)
		go func(b *BotIdentity) {
			defer wg.Done()
			if err := b.Client.WaitReady(ctx); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("wait ready %q: %w", b.ID, err))
				mu.Unlock()
			}
		}(bi)
	}
	wg.Wait()
	return errors.Join(errs...)
}

// ReadyStatus reports aggregate readiness across all configured identities.
func (r *BotRegistry) ReadyStatus() (bool, string) {
	r.mu.Lock()
	closing := r.closing
	r.mu.Unlock()
	if closing {
		return false, "shutting down"
	}
	for _, bi := range r.identities {
		ready, reason := bi.Client.ReadyStatus()
		if !ready {
			return false, fmt.Sprintf("%s: %s", bi.ID, reason)
		}
	}
	return true, "ready"
}

// IsReady reports whether all configured identities are currently ready.
func (r *BotRegistry) IsReady() bool {
	ready, _ := r.ReadyStatus()
	return ready
}

// EvaluateEmptyChannel re-evaluates empty-channel departure timers across all identities
// for guildID (for example, after per-guild settings change).
func (r *BotRegistry) EvaluateEmptyChannel(guildID snowflake.ID) {
	if r == nil || guildID == 0 {
		return
	}
	for _, bi := range r.identities {
		if bi != nil && bi.Client != nil {
			bi.Client.evaluateEmptyChannel(guildID)
		}
	}
}

// Latency returns the maximum heartbeat latency across all configured identities.
func (r *BotRegistry) Latency() time.Duration {
	var maxLat time.Duration
	for _, bi := range r.identities {
		if lat := bi.Client.Latency(); lat > maxLat {
			maxLat = lat
		}
	}
	return maxLat
}

// ActiveVoiceSessions returns the total active voice sessions across all identities.
func (r *BotRegistry) ActiveVoiceSessions() int {
	total := 0
	for _, bi := range r.identities {
		total += bi.Client.ActiveVoiceSessions()
	}
	return total
}

// Shutdown concurrently shuts down all configured identities within ctx.
func (r *BotRegistry) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	r.mu.Lock()
	if r.shutdownDone != nil {
		done := r.shutdownDone
		r.mu.Unlock()
		select {
		case <-done:
			r.mu.Lock()
			err := r.shutdownErr
			r.mu.Unlock()
			return err
		case <-ctx.Done():
			return errors.Join(ErrShutdownTimeout, ctx.Err())
		}
	}
	done := make(chan struct{})
	r.shutdownDone = done
	r.closing = true
	r.mu.Unlock()

	r.allocator.Close()
	if r.router != nil && r.router.mediaIndex != nil {
		_ = r.router.mediaIndex.Close(ctx)
	}

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, bi := range r.identities {
		wg.Add(1)
		go func(b *BotIdentity) {
			defer wg.Done()
			if err := b.Client.Shutdown(ctx); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("shutdown identity %q: %w", b.ID, err))
				mu.Unlock()
			}
		}(bi)
	}
	wg.Wait()

	err := errors.Join(errs...)
	r.mu.Lock()
	r.shutdownErr = err
	r.mu.Unlock()
	close(done)
	return err
}
