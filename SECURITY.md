# Security Policy

Cadence is a self-hosted application that connects to Discord and may
store application data and service credentials. Security reports are
taken seriously. Please help us handle potential vulnerabilities
responsibly.

## Supported Versions

Cadence is under active development and does not yet have a stable
general-use release.

Until stable releases are published, security fixes will generally be
developed against the current development version. Whether older
releases receive fixes will be determined when a release and support
policy is established.

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub
issues, discussions, or pull requests.**

If GitHub's private vulnerability reporting is enabled for this
repository, use the repository's **Report a vulnerability** feature
under the Security tab to submit a confidential report.

If private vulnerability reporting is unavailable, contact the
maintainers through a verified private contact method published by the
GotCode organization. Do not include vulnerability details in a public
post while seeking the correct reporting channel.

When reporting a potential vulnerability, include as much of the
following information as you safely can:

- A description of the issue and its potential impact.
- The affected Cadence version, commit, or component.
- The environment and configuration relevant to reproducing it.
- Clear reproduction steps or a proof of concept, if available.
- Any suggested mitigation or fix.

Please do not include real Discord bot tokens, provider credentials,
passwords, private user data, or other secrets in a report. Use
redacted examples and synthetic test data.

## What to Expect

The maintainers will review reports and may ask for additional
information to understand or reproduce the issue. If a report is
confirmed, the maintainers will work to assess its severity, develop
a fix or mitigation, and coordinate disclosure.

Cadence is an actively developed project, and no fixed response or
resolution time is currently guaranteed. Please allow maintainers
reasonable time to investigate before making vulnerability details
public.

## Scope and Responsible Research

Reports are welcome for security issues in Cadence itself, including
issues involving authentication or authorization, credential handling,
sensitive data exposure, unsafe input handling, dependency usage,
network services, and isolation between Discord servers or playback
sessions.

Please conduct testing only against systems and Discord applications
you own or are explicitly authorized to test. Avoid actions that
disrupt other users, access data that is not yours, or degrade services.
Do not attempt to exploit a suspected issue beyond what is necessary
to demonstrate it safely.

Third-party services such as Discord, YouTube, and other future
providers have their own security reporting processes. Vulnerabilities
in those services should be reported to their respective maintainers.
