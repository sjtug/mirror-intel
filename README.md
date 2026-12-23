# mirror-intel

The intelligent mirror redirector middleware for SJTUG.

For more information about our mirror service, refer to https://github.com/sjtug/mirror-docker-unified/wiki

## Usage

First of all, put `Rocket.toml` in the same folder as `mirror-intel`. Then,

```sh
RUST_LOG=info ./mirror-intel
```

Or set environment variable `ROCKET_TOML_PATH` to the path of `Rocket.toml`.

```sh
RUST_LOG=info ROCKET_TOML_PATH=Rocket.toml ./mirror-intel
```

For more advanced usage, you may refer to `mirror-intel` service defined in [mirror-docker-siyuan](https://github.com/sjtug/mirror-docker-siyuan).

After starting `mirror-intel`, it will serve on HTTP port 8000. You may set package manager with `localhost:8000` endpoint,
and start testing.

## Supported Repos

See `Rocket.toml`.

## Configuration

Please refer to `Rocket.toml` for more information.

### Omniflake

To serve `/omniflake/flake.tar.gz`, set `omniflake_local_path` in
`[default.endpoints]` to a trusted directory populated by an external sync job.
Publish `releases/omniflake-<id>.tar.gz` before writing its **basename** to
`latest.txt`. Use a new name for each release and retain old files: Nix can
lock the `/omniflake/releases/...` URL advertised by `Link: rel="immutable"`.
Set `base_url` to the public mirror origin. Release URLs are cacheable for a year.

`/omniflake/tarballs/<owner>/<repo>/<rev>.tar.gz` uses the normal S3 cache
and the `omniflake` endpoint (default `https://codeload.github.com`) for
GitHub `legacy.tar.gz` archives. Only 40-character lowercase hex revisions
and explicitly allowed repositories are accepted. To enable this independently
of local releases, configure `[default.omniflake]` as shown in `Rocket.toml`:

- `allow` and `allow_file` are additive. Entries are case-insensitive
  `owner/repo` names, one per line in the file; `#` starts a comment.
  The upstream path and cache key use lowercase owner and repository names.
  Existing mixed-case keys are not migrated; the cache refills on demand.
  By default no repository is allowed. An unavailable file grants no access.
- A nonblank `MIRROR_INTEL_OMNIFLAKE_ALLOW_FILE` overrides `allow_file`.
  Change the file's modification time or size when updating it.
- `/omniflake/ALL.txt` publishes the local `ALL.txt`, falling back to the
  **entire allow file, including comments**. Use only public data. A local
  `ALL.txt` does not grant access unless also configured as `allow_file`.

## S3 upload health

```mermaid
flowchart LR
    Start{read_only?}
    Start -- yes --> Disabled["Not applicable<br/>metric = -1"]
    Start -- no --> Probe["PutObject + DeleteObject canary"]
    Probe -- success --> Healthy["Healthy<br/>metric = 1<br/>cache fills enabled"]
    Probe -- failure --> Degraded["Degraded<br/>metric = 0<br/>cache fills paused"]
    Healthy -- every healthcheck_interval_secs --> Probe
    Degraded -- every healthcheck_interval_secs --> Probe
```

When `read_only = false`, mirror-intel requires non-empty `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` environment variables. It performs an authenticated
`PutObject` canary at startup and then at `healthcheck_interval_secs`, deleting
the canary after each probe. Each PutObject and DeleteObject operation uses
`healthcheck_timeout_secs` as its timeout.

A failed probe changes `s3_put_object_healthy` to `0` and pauses new cache fills
while cache hits and upstream responses continue to be served. A later
successful probe changes the metric to `1` and automatically resumes cache
fills. Read-only instances expose `-1` because authenticated upload health does
not apply. Status transitions and failed canary cleanup attempts are also
logged.

## Temporary cache size

Mirror-intel scans `buffer_path` in a background blocking task at startup and
then every `cache_size_scan_interval_secs` seconds (default: 3600). Prometheus
scrapes never traverse the directory. The `/metrics` endpoint exposes:

- `mirror_intel_cache_size_bytes`: apparent size of regular files below
  `buffer_path`;
- `mirror_intel_cache_size_scan_success`: `1` when the latest scan succeeded,
  otherwise `0`;
- `mirror_intel_cache_size_scan_timestamp_seconds`: Unix timestamp of the latest
  successful scan.

A failed scan preserves the last successful size and timestamp. Symlinks are
not followed, so scanning cannot leave the configured cache directory.

## Detail

* mirror-intel will first query if object exists in s3 backend
* if yes, it will redirect user to s3 object storage
* otherwise, it will redirect user to original site, and submit task for download
* the task will download file from original site and upload it to s3 backend
