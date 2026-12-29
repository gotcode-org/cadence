# Changelog

Notable changes to Cadence are documented here.

Entries describe delivered changes rather than simply listing completed
tasks. Each entry references the work item that motivated the change.

## Unreleased

### Added

- Established the `gotcode.org/gotcode/cadence` 6.0.0 production Go module,
  `cmd/cadence` entrypoint, YAML/environment/flag configuration (`internal/config`)
  with `Secret` redaction, redacted `slog` logging, Prometheus `/metrics`, and
  `/healthz`/`/readyz` HTTP endpoints (`internal/observe`) with bounded signal
  shutdown. (`01MAZR3H1G859RPGPQZ289ZT20`)

### Changed

- Nothing yet.

### Fixed

- Nothing yet.

### Removed

- Nothing yet.

## Releases

<!--
Add new releases below this line, newest first.

Use the following structure:

## [X.Y.Z] - YYYY-MM-DD

### Added
- Description of the delivered change. ([WORK_ITEM_ID](path/to/work-item.md))

### Changed
- Description of the delivered change. ([WORK_ITEM_ID](path/to/work-item.md))

### Fixed
- Description of the delivered fix. ([WORK_ITEM_ID](path/to/work-item.md))

### Removed
- Description of the removed functionality. ([WORK_ITEM_ID](path/to/work-item.md))

Only include sections that have entries. Use the actual work-item path
from the repository's approved project-tracking convention.
-->
