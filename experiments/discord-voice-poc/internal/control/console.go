// Package control provides a bounded stdin/script command console for the
// Discord voice POC without coupling to Discord gateway or transport internals.
package control

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/disgoorg/snowflake/v2"

	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/config"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/dave"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/observe"
	"gotcode.org/gotcode/cadence/experiments/discord-voice-poc/internal/voice"
)

const (
	defaultCommandTimeout = 20 * time.Second
	defaultAltFreqHz      = 550.0
	defaultPrompt         = "voicepoc> "
)

var (
	// ErrNilController indicates a nil Controller was passed to NewConsole.
	ErrNilController = errors.New("console controller is nil")
	// ErrNilInput indicates a nil io.Reader was passed to NewConsole.
	ErrNilInput = errors.New("console input reader is nil")
	// ErrNilOutput indicates a nil io.Writer was passed to NewConsole.
	ErrNilOutput = errors.New("console output writer is nil")
)

// Controller defines the session, DAVE, and runtime inspection operations driven by Console.
type Controller interface {
	Join(ctx context.Context, guildID, channelID snowflake.ID) error
	Move(ctx context.Context, guildID, channelID snowflake.ID) error
	Skip(guildID snowflake.ID, freqHz float64) error
	Pause(guildID snowflake.ID) error
	Resume(guildID snowflake.ID) error
	Leave(ctx context.Context, guildID snowflake.ID) error
	Status() []voice.SessionSnapshot
	EpochCode(ctx context.Context, guildID snowflake.ID) (string, error)
	WaitDAVEReady(ctx context.Context, guildID snowflake.ID) (time.Duration, error)
	RuntimeSnapshot(forceGC bool) observe.RuntimeSnapshot
}

// Options configures a Console instance.
type Options struct {
	Presets          []config.GuildPreset
	DefaultAltFreqHz float64
	CommandTimeout   time.Duration
	Prompt           string
	Logger           *slog.Logger
}

// Console reads line commands from an io.Reader (interactive stdin or deterministic script)
// and dispatches them against a Controller with bounded per-command timeouts.
type Console struct {
	in             io.Reader
	out            io.Writer
	ctrl           Controller
	commandTimeout time.Duration
	altFreqHz      float64
	prompt         string
	logger         *slog.Logger

	presetsByLabel map[string]config.GuildPreset
	presetsByGuild map[snowflake.ID]config.GuildPreset
}

// NewConsole validates inputs and constructs a command Console.
func NewConsole(in io.Reader, out io.Writer, ctrl Controller, opts Options) (*Console, error) {
	if in == nil {
		return nil, ErrNilInput
	}
	if out == nil {
		return nil, ErrNilOutput
	}
	if ctrl == nil {
		return nil, ErrNilController
	}
	if opts.CommandTimeout < 0 {
		return nil, fmt.Errorf("command timeout must be non-negative, got %s", opts.CommandTimeout)
	}
	if opts.CommandTimeout == 0 {
		opts.CommandTimeout = defaultCommandTimeout
	}
	if opts.DefaultAltFreqHz < 0 {
		return nil, fmt.Errorf("default alt frequency must be non-negative, got %v", opts.DefaultAltFreqHz)
	}
	if opts.DefaultAltFreqHz == 0 {
		opts.DefaultAltFreqHz = defaultAltFreqHz
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	byLabel := make(map[string]config.GuildPreset, len(opts.Presets))
	byGuild := make(map[snowflake.ID]config.GuildPreset, len(opts.Presets))
	for _, p := range opts.Presets {
		if label := strings.ToUpper(strings.TrimSpace(p.Label)); label != "" {
			byLabel[label] = p
		}
		if p.GuildID != 0 {
			byGuild[p.GuildID] = p
		}
	}

	return &Console{
		in:             in,
		out:            out,
		ctrl:           ctrl,
		commandTimeout: opts.CommandTimeout,
		altFreqHz:      opts.DefaultAltFreqHz,
		prompt:         opts.Prompt,
		logger:         logger,
		presetsByLabel: byLabel,
		presetsByGuild: byGuild,
	}, nil
}

// Run processes commands sequentially until quit, EOF, or ctx cancellation.
// Reading is synchronous in the caller goroutine so scripted EOF exits immediately
// without background reader goroutines.
func (c *Console) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	scanner := bufio.NewScanner(c.in)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.prompt != "" {
			fmt.Fprint(c.out, c.prompt)
		}
		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				return err
			}
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		fields := strings.Fields(line)
		quit, err := c.dispatch(ctx, fields[0], fields[1:])
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			c.logger.Warn("console command failed", slog.String("cmd", strings.ToLower(fields[0])), slog.Any("err", err))
			fmt.Fprintf(c.out, "error: %v\n", err)
			continue
		}
		if quit {
			return nil
		}
	}
}

func (c *Console) dispatch(ctx context.Context, rawCmd string, args []string) (bool, error) {
	cmd := strings.ToLower(rawCmd)
	switch cmd {
	case "join":
		return false, c.cmdJoin(ctx, args)
	case "move":
		return false, c.cmdMove(ctx, args)
	case "skip":
		return false, c.cmdSkip(args)
	case "pause":
		return false, c.cmdPause(args)
	case "resume":
		return false, c.cmdResume(args)
	case "leave":
		return false, c.cmdLeave(ctx, args)
	case "status":
		return false, c.cmdStatus(args)
	case "dave":
		return false, c.cmdDAVE(ctx, args)
	case "stats":
		return false, c.cmdStats(args)
	case "sleep":
		return false, c.cmdSleep(ctx, args)
	case "help":
		return false, c.cmdHelp(args)
	case "quit", "exit":
		if len(args) != 0 {
			return false, fmt.Errorf("usage: %s", cmd)
		}
		fmt.Fprintln(c.out, "bye")
		return true, nil
	default:
		return false, fmt.Errorf("unknown command %q (type 'help' for usage)", rawCmd)
	}
}

func (c *Console) cmdJoin(ctx context.Context, args []string) error {
	if len(args) < 1 || len(args) > 2 {
		return errors.New("usage: join <guild|label> [channel|alias]")
	}
	guildID, preset, ok, err := c.resolveGuild(args[0])
	if err != nil {
		return err
	}

	var channelID snowflake.ID
	if len(args) == 2 {
		channelID, err = resolveChannel(args[1], preset, ok)
		if err != nil {
			return err
		}
	} else {
		if !ok || len(preset.Channels) == 0 {
			return fmt.Errorf("guild %s has no default preset channel; specify channel ID", guildID)
		}
		channelID = preset.Channels[0]
	}

	cmdCtx, cancel := context.WithTimeout(ctx, c.commandTimeout)
	defer cancel()
	if err := c.ctrl.Join(cmdCtx, guildID, channelID); err != nil {
		return err
	}
	fmt.Fprintf(c.out, "joined guild=%s channel=%s\n", guildID, channelID)
	return nil
}

func (c *Console) cmdMove(ctx context.Context, args []string) error {
	if len(args) != 2 {
		return errors.New("usage: move <guild|label> <channel|alias>")
	}
	guildID, preset, ok, err := c.resolveGuild(args[0])
	if err != nil {
		return err
	}
	channelID, err := resolveChannel(args[1], preset, ok)
	if err != nil {
		return err
	}

	cmdCtx, cancel := context.WithTimeout(ctx, c.commandTimeout)
	defer cancel()
	if err := c.ctrl.Move(cmdCtx, guildID, channelID); err != nil {
		return err
	}
	fmt.Fprintf(c.out, "moved guild=%s channel=%s\n", guildID, channelID)
	return nil
}

func (c *Console) cmdSkip(args []string) error {
	if len(args) < 1 || len(args) > 2 {
		return errors.New("usage: skip <guild|label> [freq_hz]")
	}
	guildID, preset, ok, err := c.resolveGuild(args[0])
	if err != nil {
		return err
	}
	freqHz := c.altFreqHz
	if ok && preset.SkipToneHz > 0 {
		freqHz = preset.SkipToneHz
	}
	if len(args) == 2 {
		v, err := strconv.ParseFloat(args[1], 64)
		if err != nil {
			return fmt.Errorf("invalid frequency %q: %w", args[1], err)
		}
		freqHz = v
	}
	if err := c.ctrl.Skip(guildID, freqHz); err != nil {
		return err
	}
	fmt.Fprintf(c.out, "skipped guild=%s freq_hz=%.1f\n", guildID, freqHz)
	return nil
}

func (c *Console) cmdPause(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: pause <guild|label>")
	}
	guildID, _, _, err := c.resolveGuild(args[0])
	if err != nil {
		return err
	}
	if err := c.ctrl.Pause(guildID); err != nil {
		return err
	}
	fmt.Fprintf(c.out, "paused guild=%s\n", guildID)
	return nil
}

func (c *Console) cmdResume(args []string) error {
	if len(args) != 1 {
		return errors.New("usage: resume <guild|label>")
	}
	guildID, _, _, err := c.resolveGuild(args[0])
	if err != nil {
		return err
	}
	if err := c.ctrl.Resume(guildID); err != nil {
		return err
	}
	fmt.Fprintf(c.out, "resumed guild=%s\n", guildID)
	return nil
}

func (c *Console) cmdLeave(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: leave <guild|label>")
	}
	guildID, _, _, err := c.resolveGuild(args[0])
	if err != nil {
		return err
	}
	cmdCtx, cancel := context.WithTimeout(ctx, c.commandTimeout)
	defer cancel()
	if err := c.ctrl.Leave(cmdCtx, guildID); err != nil {
		return err
	}
	fmt.Fprintf(c.out, "left guild=%s\n", guildID)
	return nil
}

func (c *Console) cmdStatus(args []string) error {
	if len(args) != 0 {
		return errors.New("usage: status")
	}
	snapshots := c.ctrl.Status()
	if len(snapshots) == 0 {
		fmt.Fprintln(c.out, "no active guild sessions")
		return nil
	}
	for _, s := range snapshots {
		fmt.Fprintf(
			c.out,
			"guild=%s state=%s channel=%s freq=%.1f eof=%t dave_avail=%t dave_v=%d dave_ready=%t e2ee=%t epoch=%d degraded=%t frames=%d silence=%d held=%d dropped=%d resync=%d write_err=%d p99=%s",
			s.GuildID,
			s.State,
			s.ChannelID,
			s.FrequencyHz,
			s.SourceEOF,
			s.DAVEAvailable,
			s.DAVE.ProtocolVersion,
			s.DAVE.ProtocolReady,
			s.DAVE.E2EEActive,
			s.DAVE.EpochID,
			s.DAVE.Degraded,
			s.Stats.FramesSent,
			s.Stats.SilenceFramesSent,
			s.Stats.DAVEHeldTicks,
			s.Stats.DroppedFrames,
			s.Stats.ResyncCount,
			s.Stats.WriteErrors,
			s.Stats.LatenessP99,
		)
		if s.VoiceServerEndpoint != "" {
			fmt.Fprintf(c.out, " endpoint=%s", s.VoiceServerEndpoint)
		}
		if s.LastErr != nil {
			fmt.Fprintf(c.out, " last_err=%q", s.LastErr.Error())
		}
		fmt.Fprintln(c.out)
	}
	return nil
}

func (c *Console) cmdDAVE(ctx context.Context, args []string) error {
	if len(args) < 1 || len(args) > 2 {
		return errors.New("usage: dave <guild|label> [wait]")
	}
	guildID, _, _, err := c.resolveGuild(args[0])
	if err != nil {
		return err
	}

	waitForReady := false
	if len(args) == 2 {
		if strings.EqualFold(args[1], "wait") {
			waitForReady = true
		} else {
			return errors.New("usage: dave <guild|label> [wait]")
		}
	}

	cmdCtx, cancel := context.WithTimeout(ctx, c.commandTimeout)
	defer cancel()

	var (
		waited  string
		waitErr error
	)
	if waitForReady {
		var dur time.Duration
		dur, waitErr = c.ctrl.WaitDAVEReady(cmdCtx, guildID)
		if waitErr == nil {
			waited = dur.String()
		}
	}

	var found *voice.SessionSnapshot
	for _, s := range c.ctrl.Status() {
		if s.GuildID == guildID {
			cp := s
			found = &cp
			break
		}
	}
	if found == nil {
		if waitErr != nil {
			return fmt.Errorf("wait DAVE ready: %w", waitErr)
		}
		return fmt.Errorf("%w: guild %s", voice.ErrSessionNotFound, guildID)
	}

	codeCtx := cmdCtx
	var cancelCode context.CancelFunc
	if codeCtx.Err() != nil && ctx.Err() == nil {
		codeCtx, cancelCode = context.WithTimeout(ctx, min(c.commandTimeout, 2*time.Second))
		defer cancelCode()
	}
	code, codeErr := c.ctrl.EpochCode(codeCtx, guildID)
	if waited != "" {
		fmt.Fprintf(c.out, "dave guild=%s wait_ready=%s", guildID, waited)
	} else {
		fmt.Fprintf(c.out, "dave guild=%s", guildID)
	}
	fmt.Fprintf(
		c.out,
		" available=%t v=%d proto_ready=%t e2ee=%t epoch=%d degraded=%t degraded_dur=%s commits=%d/%d welcomes=%d/%d panics=%d proposals_rejected=%d recovery=%d recovery_transport=%d transport_retry_dur=%s replay_rejected=%d passthrough=%d transition_win=%d/%d encrypt_err=%d decrypt_err=%d downgrade_v0=%d",
		found.DAVEAvailable,
		found.DAVE.ProtocolVersion,
		found.DAVE.ProtocolReady,
		found.DAVE.E2EEActive,
		found.DAVE.EpochID,
		found.DAVE.Degraded,
		found.DAVE.Stats.DegradedDuration,
		found.DAVE.Stats.CommitsProcessed,
		found.DAVE.Stats.CommitsFailed,
		found.DAVE.Stats.WelcomesJoined,
		found.DAVE.Stats.WelcomesFailed,
		found.DAVE.Stats.WelcomePanics,
		found.DAVE.Stats.ProposalsRejected,
		found.DAVE.Stats.RecoveryAttempts,
		found.DAVE.Stats.RecoveryAttemptsTransport,
		found.DAVE.Stats.TransportRetryDuration,
		found.DAVE.Stats.RejectedReplayFrames,
		found.DAVE.Stats.PassthroughFrames,
		found.DAVE.Stats.TransitionWindows,
		found.DAVE.Stats.TransitionFrames,
		found.DAVE.Stats.EncryptFailures,
		found.DAVE.Stats.DecryptFailures,
		found.DAVE.Stats.DowngradeToV0,
	)
	switch {
	case codeErr == nil:
		fmt.Fprintf(c.out, " epoch_code=%q\n", code)
	case errors.Is(codeErr, dave.ErrNoActiveEpoch):
		fmt.Fprintln(c.out, " epoch_code=none(no_active_epoch)")
	default:
		fmt.Fprintf(c.out, " epoch_code_err=%q\n", codeErr.Error())
	}
	if waitErr != nil {
		return fmt.Errorf("wait DAVE ready: %w", waitErr)
	}
	return nil
}

func (c *Console) cmdStats(args []string) error {
	forceGC := false
	if len(args) > 1 {
		return errors.New("usage: stats [gc]")
	}
	if len(args) == 1 {
		if strings.EqualFold(args[0], "gc") {
			forceGC = true
		} else {
			return errors.New("usage: stats [gc]")
		}
	}

	snap := c.ctrl.RuntimeSnapshot(forceGC)
	fmt.Fprintf(
		c.out,
		"runtime ts=%s goroutines=%d heap_alloc=%d heap_inuse=%d heap_objects=%d num_gc=%d open_fds=%d fd_supported=%t guilds=%d\n",
		snap.Timestamp.Format(time.RFC3339),
		snap.Goroutines,
		snap.HeapAllocBytes,
		snap.HeapInuseBytes,
		snap.HeapObjects,
		snap.NumGC,
		snap.OpenFDs,
		snap.FDSupported,
		len(snap.Guilds),
	)
	keys := make([]string, 0, len(snap.Guilds))
	for k := range snap.Guilds {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, cmp.Compare)
	for _, gid := range keys {
		gs := snap.Guilds[gid]
		fmt.Fprintf(
			c.out,
			"  guild=%s frames=%d silence=%d held=%d dropped=%d resync=%d encode_err=%d write_err=%d p50=%s p99=%s max=%s\n",
			gid,
			gs.FramesSent,
			gs.SilenceFramesSent,
			gs.DAVEHeldTicks,
			gs.DroppedFrames,
			gs.ResyncCount,
			gs.EncodeErrors,
			gs.WriteErrors,
			gs.LatenessP50,
			gs.LatenessP99,
			gs.LatenessMax,
		)
	}
	return nil
}

func (c *Console) cmdSleep(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errors.New("usage: sleep <duration>")
	}
	dur, err := time.ParseDuration(args[0])
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", args[0], err)
	}
	if dur <= 0 {
		return fmt.Errorf("sleep duration must be positive, got %s", dur)
	}

	timer := time.NewTimer(dur)
	defer timer.Stop()
	select {
	case <-timer.C:
		fmt.Fprintf(c.out, "slept %s\n", dur)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Console) cmdHelp(args []string) error {
	if len(args) != 0 {
		return errors.New("usage: help")
	}
	fmt.Fprintln(c.out, "commands:")
	fmt.Fprintln(c.out, "  join <guild|label> [channel|alias]  join a voice channel (default: first preset channel)")
	fmt.Fprintln(c.out, "  move <guild|label> <channel|alias>  move guild to another voice channel (rejoin)")
	fmt.Fprintln(c.out, "  skip <guild|label> [freq_hz]        change tone frequency live")
	fmt.Fprintln(c.out, "  pause <guild|label>                 pause tone output while retaining voice connection")
	fmt.Fprintln(c.out, "  resume <guild|label>                resume tone output")
	fmt.Fprintln(c.out, "  leave <guild|label>                 leave voice channel in guild")
	fmt.Fprintln(c.out, "  status                              show per-guild voice, DAVE, and sender status")
	fmt.Fprintln(c.out, "  dave <guild|label> [wait]           show DAVE E2EE snapshot, stats, and public verification code")
	fmt.Fprintln(c.out, "  stats [gc]                          show runtime memory/goroutine/FD and sender stats")
	fmt.Fprintln(c.out, "  sleep <duration>                    wait duration (for scripted runs)")
	fmt.Fprintln(c.out, "  quit                                exit and shut down cleanly")
	return nil
}

func (c *Console) resolveGuild(raw string) (snowflake.ID, config.GuildPreset, bool, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, config.GuildPreset{}, false, errors.New("guild identifier cannot be empty")
	}
	if p, ok := c.presetsByLabel[strings.ToUpper(trimmed)]; ok {
		return p.GuildID, p, true, nil
	}
	id, err := snowflake.Parse(trimmed)
	if err != nil || id == 0 {
		return 0, config.GuildPreset{}, false, fmt.Errorf("unknown guild label or invalid snowflake %q", raw)
	}
	p, ok := c.presetsByGuild[id]
	return id, p, ok, nil
}

func resolveChannel(raw string, preset config.GuildPreset, hasPreset bool) (snowflake.ID, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, errors.New("channel identifier cannot be empty")
	}

	if hasPreset && len(preset.Channels) > 0 {
		upper := strings.ToUpper(trimmed)
		label := strings.ToUpper(strings.TrimSpace(preset.Label))
		idxStr := upper
		if label != "" && strings.HasPrefix(upper, label) && len(upper) > len(label) {
			idxStr = strings.TrimPrefix(upper, label)
		}
		if idx, err := strconv.Atoi(idxStr); err == nil && idx >= 1 && idx <= len(preset.Channels) {
			return preset.Channels[idx-1], nil
		}
	}

	id, err := snowflake.Parse(trimmed)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("invalid channel alias or snowflake %q", raw)
	}
	return id, nil
}
