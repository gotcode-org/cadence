# AGENTS.md

## Project Overview

Cadence is a self-hosted Discord music bot written in Go. It is designed
to run as one application that can manage multiple Discord bot identities,
Discord servers, and independent voice-channel playback sessions.

Cadence is a modular monolith, not a collection of independently deployed
services. Keep application behavior separate from external systems such
as Discord, audio providers, and persistence wherever practical. Reliability,
maintainability, concurrency correctness, and recoverability take priority
over adding features quickly.

The README describes the product and its intended capabilities. Treat
roadmap items as goals, not as evidence that a capability has already
been implemented.

## Read These Instructions First

Before changing code or project documentation:

1. Read this file in full.
2. Read [CONTRIBUTING.md](CONTRIBUTING.md) for contribution coordination,
   DCO, and Git workflow requirements.
3. Read [commenting-standard.md](commenting-standard.md) before creating
   or modifying Go source files.
4. Read [SECURITY.md](SECURITY.md) before handling a suspected
   vulnerability or security-sensitive report.
5. Read relevant design decisions and existing implementation before
   proposing or making architectural changes.

When instructions conflict, do not silently choose an interpretation.
Explain the conflict and ask the maintainer to resolve it.

## Scope and Authorization

- Work only within the scope explicitly requested or approved by the
  maintainer.
- Before editing, identify the exact files and directories that need
  to change. If the task requires work outside the approved scope, stop
  and request authorization.
- Prefer focused changes. Do not perform unrelated cleanup, broad
  refactoring, formatting, renaming, or file movement.
- Do not assume that an empty, unfinished, or apparently obsolete area
  is available for deletion or replacement.
- Do not create branches, stage files, commit, push, merge, tag, release,
  or modify repository settings unless the maintainer explicitly
  authorizes that action.
- Do not open GitHub Issues or pull requests. The project does not
  currently use them for its contribution workflow.
- Do not claim that an audit, test, build, or other check passed unless
  it was actually performed. Report skipped checks and their reasons.

## Source of Truth and Design

- Inspect the existing code, tests, configuration, and documentation
  before deciding how a change should be implemented.
- Existing behavior and verified tests are evidence; do not replace
  them with assumptions based only on the roadmap or an earlier plan.
- Preserve the modular-monolith deployment model. Do not introduce
  separate services, hosted infrastructure, or distributed-system
  complexity without explicit approval.
- Keep domain and application behavior independent of Discord,
  provider-specific APIs, and storage implementations wherever
  practical.
- Keep external integrations behind clear interfaces owned by the
  application boundary that uses them. Avoid coupling core behavior
  directly to third-party SDK types.
- Keep dependencies flowing toward stable inner application logic.
  Avoid circular dependencies and unnecessary cross-package coupling.
- Use explicit application composition and wiring. Do not introduce
  a generic dependency-injection framework or reusable application
  kernel without approval.
- Preserve independent playback-session state and correct isolation
  between Discord servers and voice channels.
- Respect Discord's constraint that a bot identity can occupy only one
  voice channel in a given guild at a time. Multiple identities may be
  managed by one Cadence process when additional same-guild sessions
  are required.
- Do not implement future provider integrations merely because an
  abstraction makes them possible. The initial product focus is
  YouTube; later providers require separate approval and provider/API
  terms research.

These are architectural boundaries, not a mandate to create abstractions
for every package or operation. Prefer the simplest design that preserves
the required boundaries and behavior.

## Go Engineering Standards

- Follow idiomatic Go and use the Go version and module configuration
  established by the repository. Do not independently upgrade the
  language/toolchain or module version.
- Use `gofmt` for Go formatting. Do not hand-format code in ways that
  conflict with `gofmt`.
- Follow [commenting-standard.md](commenting-standard.md) for every
  hand-maintained Go source file, including tests.
- Prefer small, cohesive packages with clear responsibilities and
  explicit ownership.
- Keep APIs narrow. Avoid speculative generalization, unnecessary
  interfaces, global mutable state, and package-level configuration
  setters.
- Return errors with useful context. Preserve error identity where
  callers need to inspect or classify errors.
- Make cancellation, deadlines, resource ownership, and shutdown
  behavior explicit for operations that can block or outlive a caller.
- Do not start goroutines without a clear owner, termination condition,
  and synchronization strategy.
- Protect shared mutable state deliberately. Do not rely on timing,
  sleeps, or scheduler behavior for synchronization.
- Avoid holding locks while performing blocking I/O or invoking
  callbacks unless the locking contract explicitly requires it.
- Do not introduce CGO or native runtime dependencies without explicit
  approval. Prefer portable, pure-Go implementations when practical.
- Do not add a dependency without explaining why it is needed,
  evaluating its maintenance and security posture, and obtaining
  maintainer approval.
- Do not copy third-party implementation code into the repository
  without checking its license and provenance.

## Configuration, Credentials, and Sensitive Data

- Never place real tokens, passwords, API keys, private certificates,
  or other secrets in source code, tests, examples, documentation,
  command output, or Git history.
- Use synthetic values in tests and examples. Redact secrets from logs,
  errors, diagnostics, and support material.
- Treat configuration and credentials as separate concerns. Do not
  silently introduce new configuration formats, precedence rules, or
  secret-storage mechanisms.
- Local environment files and credential material must remain outside
  version control. Check ignore rules before creating local secret files.
- Apply least privilege and restrictive filesystem permissions to
  locally stored credentials and backups.
- Validate untrusted input at system boundaries. Do not trust Discord
  events, provider responses, persisted data, or user-controlled paths
  merely because they originate from an expected integration.
- Avoid leaking data across guilds, users, bot identities, or playback
  sessions.
- Follow [SECURITY.md](SECURITY.md) for vulnerability handling and
  responsible testing.

## Concurrency, Audio, and Session Lifecycle

Changes involving Discord gateways, voice connections, audio streams,
playback sessions, queues, or background workers require particular care.

- Define ownership for each long-lived client, connection, session,
  queue, stream, and goroutine.
- Make lifecycle transitions explicit, including startup, connection,
  reconnect, replacement, cancellation, shutdown, and failure recovery.
- Ensure cleanup is safe when operations race with cancellation,
  reconnects, or shutdown.
- Do not assume that a successful gateway event means the associated
  voice or audio operation has completed.
- Handle duplicate, delayed, reordered, and missing external events
  where the integration contract makes them possible.
- Bound waits and retries. Every retry loop and handshake must have a
  termination or recovery policy.
- Keep one session's queue, playback state, and failures isolated from
  other sessions.
- Test concurrent lifecycle transitions and failure paths, not only
  successful playback.

Do not add arbitrary sleeps to make tests or production behavior appear
stable. Use explicit events, synchronization barriers, deadlines, and
observable state transitions.

## Persistence and Data Integrity

- Treat persisted playlists, queues, configuration, history, and
  credentials as durable user data.
- Preserve data across restarts unless deletion is an explicitly
  requested behavior.
- Use migrations for persisted schema changes. Do not silently change
  the meaning or format of existing data.
- Consider interruption, partial writes, concurrent access, corruption,
  and recovery when changing persistence code.
- Do not perform destructive migrations, resets, cleanup, or data
  deletion without explicit approval and a recovery plan.
- Backups and restore behavior must be considered when changing
  persistent data formats or storage behavior.
- Never include real credentials or private user data in fixtures,
  test databases, logs, or backup examples.

## Testing and Verification

Tests are part of the implementation, not an optional afterthought.

- Add or update tests for changed behavior, including relevant error
  cases and boundary conditions.
- Prefer deterministic tests. Avoid arbitrary sleeps and dependence on
  wall-clock timing when synchronization or injected clocks can be used.
- Test concurrency-sensitive behavior with race detection where
  applicable.
- Test lifecycle and recovery behavior, including cancellation,
  reconnect, shutdown, and partial failure when relevant.
- Use fakes or controlled test doubles at external boundaries. Do not
  make ordinary unit tests depend on live Discord accounts, provider
  services, or production credentials.
- Keep tests isolated and ensure they clean up goroutines, clients,
  temporary files, and other resources they create.
- Do not weaken, delete, skip, or loosen an existing test merely to
  make a change pass. If a test is invalid or obsolete, explain why and
  obtain approval before changing its intent.

Run checks appropriate to the changed code. Once the corresponding
module and tooling exist, the expected baseline includes:

```sh
gofmt -w <changed-go-files>
go vet ./...
go test ./...
go test -race ./...
```

Run formatting in check/review mode without modifying files when
performing an audit. Do not run a write-mode formatter across the
repository unless the approved scope includes those files.

Additional lint, security, vulnerability, static-analysis, build-tag,
platform, and CGO-disabled checks may be required as the repository
tooling and supported targets are established. Inspect the actual
configuration and scripts before choosing commands; do not invent
targets or report unconfigured checks as passing.

If a check cannot run because the relevant module, tool, dependency,
service, or environment is not available, state that limitation clearly.

## Documentation

- Keep documentation consistent with actual implemented behavior.
- Distinguish implemented behavior from planned or proposed behavior.
- Update relevant documentation when a change affects user-visible
  behavior, configuration, architecture, persistence, deployment,
  security, or operational procedures.
- Do not duplicate detailed standards in multiple documents. Keep
  source-comment rules in [commenting-standard.md](commenting-standard.md)
  and contribution procedures in [CONTRIBUTING.md](CONTRIBUTING.md).
- Do not add speculative promises, unsupported compatibility claims,
  or unverified operational instructions.

## Project Planning Records and SourceVault Compatibility

The project-planning repository is the canonical home for Cadence product
plans, architecture decisions, and cross-project planning conventions.

Before creating or changing project work records, consult the current
[GotCode project-tracking convention](https://github.com/gotcode-org/project-planning/tree/main/templates/project-tracking)
and the relevant Cadence planning documents.

The proposed [SourceVault Project Storage Specification](https://github.com/gotcode-org/project-planning/blob/main/sourcevault/PROJECT-STORAGE-SPEC.md)
defines a future Git-native record format intended to be managed by
SourceVault and independently consumed by Blueprint. It is currently a
draft and is not yet an approved storage contract.

Until that specification is finalized and explicitly adopted:

- Do not invent or independently implement a competing project-record
  layout, schema, identifier convention, or workflow format.
- Follow the currently approved project-tracking convention when
  maintaining project work records.
- Treat the SourceVault specification as design context only. Its
  proposed directory layout, frontmatter, workflow schema, and sharding
  rules are not implementation requirements yet.
- Do not create SourceVault application dependencies or require a
  SourceVault service/database for Cadence development.
- Preserve the ability for project records to be imported into a future
  SourceVault-compatible repository format. Preserve existing ULIDs,
  creation dates, record content, and Git history when migrating.
- Blueprint must ultimately be able to read the finalized format
  directly from a Git repository without requiring SourceVault to be
  running. Do not make Cadence-specific assumptions that would prevent
  independent readers from interpreting the shared format.

When the storage specification is approved or materially revised, review
these instructions and update them only with explicit maintainer approval.
Do not silently promote a draft proposal into a binding engineering rule.

## Completion Report

When completing an implementation or review, report:

1. The exact files changed or inspected.
2. A concise description of the changes or findings.
3. The tests, builds, and checks actually run, with their results.
4. Checks not run and the reason they were not run.
5. Any known risks, unresolved questions, or follow-up work.
6. Any changes that would exceed the approved scope.

Separate verified facts from assumptions and recommendations. For audits,
provide explicit findings and an overall ACCEPT or REJECT conclusion.
