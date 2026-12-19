# Cadence Commenting Standard

## 1. Purpose

This document establishes the source-file header, documentation, and
commenting conventions for Cadence.

The goals are to:

- Maintain consistent documentation throughout the codebase.
- Make source files understandable without requiring readers to inspect
  every implementation detail.
- Clearly document API behavior, inputs, outputs, and concurrency
  guarantees.
- Preserve consistent formatting across exported and internal code.
- Favor useful documentation over repetitive or decorative comments.

These conventions apply to all hand-maintained Go source files,
including test files.

## 2. Mandatory Source File Header

Every applicable source file must begin with the exact contents of the
repository's root-level `HEADER` file.

Requirements:

- The contents must be reproduced verbatim.
- The header must appear before the package declaration and all other
  source content.
- No portions of the header may be omitted, rewritten, or reformatted.
- Copyright notices and license identifiers must remain unchanged.
- A blank line must separate the header from subsequent source
  documentation.

The root-level `HEADER` file is the authoritative source. Do not
maintain independent variations of it in individual source files.

Generated files and third-party code require special consideration. Do
not modify generated output or vendored code merely to insert the header
when doing so would violate the generator's or upstream project's
requirements. Any exceptions must be explicitly documented.

## 3. Formatting Standards

### 3.1 Declaration Separators

Documented functions and methods use declaration separator blocks.

Each separator consists of:

- The Go line-comment prefix (`// `).
- Exactly 86 equals characters (`=`).

The declaration name appears between the separators.

Example:

```go
// ======================================================================================
// APIKeyEnvironment.IsValid
// ======================================================================================
// IsValid reports whether the environment corresponds to an authorized operational tier.
//
// Description:
//
// Matches the receiver value against live, test, and dev variants.
//
// Inputs:
//
//   - None.
//
// Outputs:
//
//   - bool: True if the environment is recognized, false otherwise.
```

Requirements:

- The opening and closing separators must have identical widths.
- The declaration name must remain shorter than the separator.
- There must be no blank line between the closing separator and the
  summary comment.
- A blank line separates the summary from subsequent documentation
  sections.

### 3.2 Line Length

Documentation should generally target 80 columns.

This is a readability guideline, not an absolute restriction. Longer
lines are acceptable when wrapping would make the documentation less
readable, such as with URLs, identifiers, or code examples.

Go source code has no arbitrary maximum line length. Use `gofmt` and
prioritize readability.

The mandatory `HEADER` must retain its existing formatting and width.

## 4. Package Documentation

Every package must have package-level documentation.

Package documentation follows Go documentation conventions and does not
use declaration separator blocks.

Example:

```go
// Package audio provides audio encoding, processing, and playback
// capabilities for Cadence.
//
// Description:
//
// The package owns the application's audio pipeline, including
// format conversion, encoding, and playback coordination.
//
// Concurrency:
//
// Unless otherwise documented, exported operations are safe for
// concurrent use when their documented contracts are followed.
package audio
```

Requirements:

- Begin with `Package <name>`.
- Place the package comment immediately before the package declaration.
- Keep package documentation focused on the package's purpose and
  responsibilities.
- Include additional sections when they provide meaningful information.
- Scale documentation depth to package complexity.

A simple package does not need unnecessary sections or boilerplate.

## 5. Functions and Methods

Functions and methods must have declaration separator blocks and
descriptive documentation.

This applies to exported and unexported declarations, including test
functions and meaningful test helpers.

### 5.1 Summary

The first documentation sentence must:

- Begin with the declaration name.
- Clearly describe what the function or method does.
- Use concise, present-tense language.
- Avoid simply restating the implementation.

### 5.2 Documentation Sections

Use the following sections when applicable:

**Description:**

Explain behavior, important implementation contracts, assumptions, and
relevant operational details.

**Inputs:**

Document meaningful parameters, accepted values, constraints, and
special behavior.

**Outputs:**

Document return values, errors, and relevant result semantics.

**Concurrency:**

Document thread-safety guarantees, synchronization requirements,
ownership expectations, and other concurrency considerations.

Additional sections are encouraged when they improve understanding.
Examples include:

- Security
- Validation
- Error Handling
- Lifecycle
- Side Effects
- Performance
- Ordering
- Cancellation
- Resource Ownership

Do not include empty or irrelevant sections merely to satisfy a
template.

### 5.3 Concurrency Documentation

Concurrency behavior must be explicit when it matters.

Document whether a function or method:

- Is safe for concurrent use.
- Requires external synchronization.
- Mutates shared state.
- Blocks while waiting for an operation.
- Starts goroutines or background work.
- Requires callers to maintain ownership or lifecycle constraints.

Do not claim concurrency safety unless the implementation actually
guarantees it.

## 6. Types, Constants, Variables, and Fields

Types, constants, variables, errors, and struct fields must have
descriptive comments when their purpose or behavior is not self-evident.

These comments do not require declaration separator blocks.

Examples:

```go
// ErrInvalidEnvironment indicates that an API key environment is unsupported.
var ErrInvalidEnvironment = errors.New("invalid API key environment")

// APIKeyEnvironment identifies the operational environment associated
// with an API key.
type APIKeyEnvironment string

const (
    // APIKeyEnvironmentLive identifies the production environment.
    APIKeyEnvironmentLive APIKeyEnvironment = "live"

    // APIKeyEnvironmentTest identifies the testing environment.
    APIKeyEnvironmentTest APIKeyEnvironment = "test"
)
```

Requirements:

- Exported declarations must have useful documentation.
- Unexported declarations should be documented when their purpose is
  not obvious.
- Field comments should explain meaning, constraints, or behavior where
  needed.
- Comments should describe the contract rather than repeat the
  identifier.

## 7. Private Declarations

Private declarations follow the same documentation principles as
exported declarations, with documentation depth proportional to
complexity.

Use full declaration documentation when a private function or method
has:

- Meaningful behavior or business logic.
- Non-obvious inputs or outputs.
- Important error-handling behavior.
- Concurrency implications.
- Resource ownership or lifecycle responsibilities.
- Security-sensitive behavior.
- Non-obvious assumptions or invariants.

Trivial implementation helpers do not require elaborate documentation.

A short descriptive comment is sufficient when it communicates the
necessary information.

The objective is to make internal code understandable without creating
unnecessary documentation overhead.

## 8. Test Documentation

Test functions and meaningful test helpers follow the same declaration
separator convention as production functions and methods.

Test documentation should explain:

- What behavior is being tested.
- Important setup or environmental assumptions.
- Expected outcomes.
- Relevant concurrency or lifecycle conditions.

Tests should make their intent understandable without requiring readers
to reconstruct the scenario from every assertion.

Avoid comments that merely repeat the next line of test code.

## 9. Comment Quality

All comments must be accurate and maintained alongside the code they
describe.

Comments should:

- Explain intent, behavior, contracts, and non-obvious decisions.
- Describe observable behavior rather than implementation details that
  may change.
- Document important assumptions and limitations.
- Identify security and concurrency guarantees accurately.
- Use consistent terminology throughout the codebase.

Comments must not:

- Restate obvious code.
- Make guarantees the implementation does not provide.
- Preserve outdated behavior descriptions.
- Substitute for tests or validation.
- Contain unnecessary filler or decorative language.

When behavior changes, the associated documentation must be reviewed
and updated.

## 10. Compliance

All new and modified hand-maintained Go source files must follow this
standard.

Code reviews and independent audits should verify:

- The mandatory `HEADER` is present and unchanged.
- Package documentation exists and follows Go conventions.
- Declaration separators use the prescribed width.
- No blank line separates a closing declaration separator from its
  summary.
- Documentation sections are appropriate and meaningful.
- Exported declarations are adequately documented.
- Private declarations have sufficient documentation for their
  complexity.
- Concurrency, error handling, and security guarantees are accurate.
- Comments agree with the actual implementation.

Formatting and documentation compliance must be verified independently
of functional correctness.
