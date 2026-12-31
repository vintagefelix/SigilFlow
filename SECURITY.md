# Security Policy

## Supported versions

Security fixes are applied to the latest release / `main` branch.

## Reporting a vulnerability

Please do **not** open a public issue for security vulnerabilities. Use GitHub's
private vulnerability reporting on this repository (**Security → Report a vulnerability**),
or contact the maintainer privately through GitHub.

Include a description, affected version/commit, reproduction steps, and potential impact.
You will receive an acknowledgement, and we will coordinate a fix and disclosure timeline
before publishing details.

## Demo credentials

Credentials such as `sigilflow:sigilflow` in the demo manifests and seed configuration
are for local testing only. Never reuse them in production, and do not commit real
secrets or `.env` files.
