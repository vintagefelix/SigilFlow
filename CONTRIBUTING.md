# Contributing to SigilFlow

Thanks for your interest in SigilFlow. Bug reports, documentation improvements, tests,
and code contributions are all welcome.

## Development prerequisites

- Go 1.23 or newer
- Docker (only for building the container image or running the Kubernetes demo)
- PostgreSQL (only for the integration tests that use `PG_DSN`)

## Getting started

```bash
git clone https://github.com/vintagefelix/SigilFlow.git
cd SigilFlow
go build ./...
go test -count=1 ./...
```

To run the full suite including PostgreSQL-backed integration tests:

```bash
# Point PG_DSN at a disposable PostgreSQL database
PG_DSN='postgres://sigilflow:sigilflow@127.0.0.1:15432/sigilflow_it?sslmode=disable' \
  go test -count=1 -p 1 ./...
```

For the one-command Kubernetes demo, see [Quick Start](README.md#quick-start-one-command) and
`scripts/quickstart.sh`.

## Workflow

1. Fork the repository and create a topic branch from `main`:
   `git checkout -b feat/my-change` or `git checkout -b fix/my-bug`.
2. Make focused changes; keep formatting with `gofmt -w` and verify with `go vet ./...`.
3. Add or update tests for behavior changes. Run `go test -count=1 ./...` before pushing.
4. Push your branch to your fork and open a Pull Request against `main`, filling in the
   PR template. Link the related issue if there is one.
5. Address review feedback; a maintainer will merge once checks pass and the PR is approved.

Direct pushes to `main` are protected. Please do not force-push shared branches.

## Commit and privacy guidelines

- Write clear, imperative commit subjects (for example, `Fix cancel reason propagation`).
- Keep each commit focused on one logical change.
- Use an email you are comfortable publishing, or your GitHub no-reply address
  (`<id>+<username>@users.noreply.github.com`). Commit author names and emails are
  public in git history, so avoid personal addresses if you prefer to stay anonymous.
- Do not commit credentials, tokens, private keys, `.env` files, or customer data.
  Demo credentials in this repository are for local testing only.

## Coding notes

- The Go module path is `github.com/vintagefelix/sigilflow`; keep imports consistent.
- Do not add personal contact details to source headers or docs. Apache license headers
  and the `NOTICE` file should refer to the project, not private email addresses.
- When changing tag names, pipeline defaults, or seed configuration, update the code,
  `demo/configs/k8s/configcenter-seed.json`, manifests, tests, and docs together.

## License

SigilFlow is licensed under the [Apache License 2.0](LICENSE). By submitting a
contribution you agree that it will be distributed under the same license.

## Security

Do not report security vulnerabilities in public issues. See [SECURITY.md](SECURITY.md)
for private disclosure instructions.
