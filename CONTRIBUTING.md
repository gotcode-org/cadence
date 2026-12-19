# Contributing to Cadence

Thanks for your interest in contributing to Cadence!

Cadence is an actively developed, self-hosted Discord music bot written
in Go. The project is still taking shape, so thoughtful discussion,
small focused changes, and careful testing are especially valuable.

This document describes the contribution process and the expectations
that apply to contributions.

## Before You Start

For substantial changes, please discuss the proposal with the
maintainer before starting implementation. This helps establish the
intended behavior and avoids spending time on work that may not fit
the project's direction.

GitHub Issues are not used for bug reports, feature requests, or
project discussions. Please use the project's established
communication channels and coordinate directly with the maintainer.

When reporting a bug, include relevant versions, environment details,
logs with secrets removed, and reliable reproduction steps where
possible.

For security vulnerabilities, do not disclose them through public
channels. Follow the private reporting guidance in [SECURITY.md](SECURITY.md).

## Development Guidelines

- Keep changes focused and avoid unrelated cleanup.
- Prefer clear, maintainable Go code over clever or unnecessarily
  complex abstractions.
- Consider concurrency, cancellation, resource ownership, and
  shutdown behavior when changing long-running or asynchronous code.
- Preserve the separation between application behavior and external
  systems such as Discord, audio providers, and persistence.
- Add or update tests for behavior changed by a contribution.
- Update documentation when behavior, configuration, architecture, or
  operational expectations change.
- Never commit credentials, tokens, private data, generated binaries,
  or local environment files.

Repository-specific development instructions will be documented in
[AGENTS.md](AGENTS.md) as the project's engineering standards are
established. Please read and follow those instructions before making
code changes.

## Code Quality and Tests

Before submitting a change, run the formatting, tests, and static
checks relevant to the files you changed. At a minimum, Go
contributions should be formatted with `gofmt` and pass the applicable
Go tests and `go vet`.

Changes involving concurrency should receive particular attention to
race detection and lifecycle testing. Changes affecting supported
platforms or build configurations should be checked against the
relevant targets.

If a check cannot be run, explain why and include the result of the
checks that were run. Do not claim that a check passed unless it was
actually completed successfully.

The repository's development instructions may define additional
required checks as the project matures.

## Git and Commit Guidelines

Use focused commits with clear, descriptive messages. Avoid combining
unrelated changes in a single commit.

**Every commit contributed to Cadence must include a
Developer Certificate of Origin (DCO) sign-off.**

Use Git's `-s` option when creating each commit:

```sh
git commit -s -m "Describe the change"
```

Git adds a sign-off trailer to the commit message, for example:

```text
Signed-off-by: Your Name <your-email@example.com>
```

The sign-off identity must be your own name and email address, and
must accurately identify you as the person making the DCO certification.
Configure Git's `user.name` and `user.email` accordingly before
committing. Do not copy another contributor's sign-off or add a
sign-off on someone else's behalf.

The sign-off is a certification under the terms of the
[Developer Certificate of Origin](DCO). Read that document before
contributing. A commit without the required sign-off does not satisfy
the project's contribution requirements.

For this project, a DCO sign-off is required on **every commit**, not
just the final commit in a series.

## Contribution Workflow

Cadence does not currently use GitHub Issues or GitHub pull requests
as part of its contribution workflow. Do not open an issue or pull
request expecting it to be reviewed, tracked, or merged.

Coordinate proposed contributions directly with the maintainer
through the project's established communication channels before
beginning implementation. Agree on the scope, approach, and review
expectations first.

When a contribution is requested or coordinated, provide:

1. A clear explanation of the problem or motivation.
2. A description of the changes and their externally observable
   behavior.
3. Links to any relevant design discussions or project context.
4. A summary of tests and checks run, including anything not completed.
5. Any compatibility, migration, configuration, or operational impacts.

The project may use other review and integration methods as appropriate.
This workflow may change as the project and its contributor community
evolve.

## Licensing

By submitting a contribution, you agree that it may be distributed
under the project's license: the GNU General Public License, version 3
or (at your option) any later version. See [LICENSE](LICENSE).

You must have the right to submit the contribution under that license
and must complete the DCO certification for every commit you contribute.
