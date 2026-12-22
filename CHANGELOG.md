# Changelog

All notable changes to this project are documented here.

The project was renamed from **llmrouter** to **sturnus** in 5.0.0. The previous
name collided with other projects, and as the project matured it made sense to
rename it.

Releases up to and including 4.3.0 were published under the `llmrouter` name;
their history lives in the git log and tags.

## [5.3.2] - 2026-12-22

### Fixed

- Replaced the yanked `pin-project-lite` 0.2.17 in the lockfile with 0.2.19
  and updated Serde to 1.0.230.

### Changed

- Outbound TLS now uses AWS-LC through rustls 0.23.49, matching the provider
  used by `gcp_auth` 0.13.1.
- Building from source now requires Rust 1.89 or newer, up from 1.87.

## [5.3.1] - 2026-11-30

### Security

- **Patched dependencies** on the outbound TLS and HTTP/2 path: rustls 0.23.46
  (RUSTSEC-2026-0285, -0346, -0348, -0349), rustls-webpki 0.103.17
  (RUSTSEC-2026-0382), webpki-root-certs 1.0.12 (RUSTSEC-2026-0383), h2 0.4.21
  (RUSTSEC-2026-0258) and url 2.5.9 (RUSTSEC-2026-0592).

## [5.3.0] - 2026-08-25

### Added

- **Per-provider request headers** via a new `headers` map on any provider,
  sent on every outbound request to it. This covers upstream options carried as
  headers rather than body fields, such as pinning a Vertex provider to
  provisioned throughput with `X-Vertex-AI-LLM-Request-Type`. Headers sturnus
  sets itself, those framing or routing the request, and the hop-by-hop set fail
  startup rather than being silently dropped, as do two keys differing only in
  case.

## [5.2.1] - 2026-08-25

### Fixed

- **Vertex AI multi-region locations** now resolve to their Representative
  Endpoint hosts (`aiplatform.us.rep.googleapis.com`,
  `aiplatform.eu.rep.googleapis.com`). Previously `location = "us"` or `"eu"`
  built a regional hostname that returns `400 Invalid hostname`, so reaching a
  multi-region required an explicit `base_url` override.

## [5.2.0] - 2026-07-14

### Added

- **Optional separate metrics listener** via a new `metrics_listen` config key.
  When set (e.g. `metrics_listen = "0.0.0.0:4040"`), the observability endpoints
  (`/metrics`, `/health`, `/healthz`, `/status`) are served on a second socket
  that never exposes the proxy, so `listen` can bind loopback for the
  credential-bearing proxy while Prometheus still scrapes metrics off a routable
  address. On shutdown this listener stays up until the proxy has finished
  draining, so the final scrape window isn't lost.

## [5.1.0] - 2026-07-14

### Added

- **healthcheck subcommand** added to support exec probe healthchecks.

## [5.0.0] - 2026-06-17

Project renamed from `llmrouter` to `sturnus`. This is a breaking release: the
binary, crate, container image, Prometheus metric names, response header, and
environment variables all change name, and the routing config fields deprecated
since 4.1/4.2 are removed.

### Changed (breaking)

- **Prometheus metrics renamed** `llmrouter_* → sturnus_*`: `sturnus_requests_total`,
  `sturnus_ttfc_seconds`, `sturnus_latency_seconds`, `sturnus_errors_total`,
  `sturnus_buffer_rejections_total`. Update dashboards, alerts, and recording rules.
- **Response header renamed** `x-llmrouter-provider → x-sturnus-provider`. Update any
  client keying off the old header.
- **Environment variables renamed** `LLMROUTER_LOG_FORMAT → STURNUS_LOG_FORMAT`; the
  default `RUST_LOG` filter is now `sturnus=info`.
- **Binary, crate, and container image renamed** to `sturnus`; the image is published
  to `ghcr.io/sturnus-dev/sturnus` and releases to `github.com/sturnus-dev/sturnus`.

### Removed

- **Deprecated `routing` fields dropped**: `explore_ratio` (no-op since 4.1.0),
  `error_decay_secs` and `max_error_window_entries` (no-ops since 4.2.0). They were
  already ignored; a config that still sets them now loads with the keys ignored
  rather than logging a deprecation warning.

### Migration

- Rename the metric prefix in any Grafana/Prometheus dashboards and alert rules
  (`llmrouter_` → `sturnus_`).
- Replace reads of `x-llmrouter-provider` with `x-sturnus-provider`.
- Update the binary/image name and any `LLMROUTER_LOG_FORMAT` env var.
- Existing `config.toml` files still load. The removed `routing` fields
  (`explore_ratio`, `error_decay_secs`, `max_error_window_entries`) are now silently
  ignored; delete them to keep configs tidy.
