<!-- Project:   dfe-fetcher                         -->
<!-- File:      docs/cloud-setup/supply-chain.md     -->
<!-- Purpose:   Supply-chain registry sources setup guide -->
<!-- Language:  Markdown                              -->
<!--                                                  -->
<!-- License:   BUSL-1.1                          -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED           -->

# Supply-Chain Registry Setup for dfe-fetcher

What an operator needs to configure so dfe-fetcher can watch public
package registries (PyPI, crates.io, Go module proxy) for supply-chain
takeover of the packages your organisation owns.

## Overview

These three sources poll public, unauthenticated registry APIs. On each tick the fetcher reads the metadata of every configured package and emits the records in the table below. Downstream tooling compares ticks to detect unexpected publications, yanks or commit-hash drift - the classic indicators of a hijacked package.

| Source | Endpoint(s) | Record unit | Auth |
| --- | --- | --- | --- |
| `pypi` | `https://pypi.org/pypi/<package>/json` | one record per package | no credentials |
| `crates_io` | `https://crates.io/api/v1/crates/<name>` and `.../<name>/versions` | one record per crate (without its versions) and one per version | no credentials |
| `go_modules` | `https://proxy.golang.org/<module>/@v/list` then `.../@v/<version>.info` | one record per module (the first 100 versions of the list, and their info) | no credentials |

No source needs authentication. The one "setup" step is
deciding which packages you own and listing them. Each source accepts an `api_url_override` so you can point at an internal mirror or a
test server.

The three sources are the shipped `pypi`, `crates_io` and `go_modules` profiles (`crates/fetcher/profiles/`) and each typed block below maps onto an instance of its profile at load. A 404 for a configured name is an empty answer and the other names still land. A 5xx or 429 on one name is retried with backoff. A name that still fails after the retries, or that the registry rejects, fails that unit's tick. The unit doesn't fetch the names after it until it answers or is taken off the list. `crates_io` has two units, `metadata` and `versions`, and each walks the list on its own.

The Go source fetches at most 100 versions' `.info` per module per tick in list order. A version whose `.info` answers 404 is left out of the row. The proxy's list isn't in version order, so the versions past the 100 aren't the oldest. For a module with more, the fetcher logs a warning with the `skipped` count and the first 20 skipped versions. `dfe_fetcher_manifest_items_skipped_total` counts every one.

## Prerequisites

- Network egress from the fetcher host to the public registry endpoints
  above (or to your internal mirror, if you set `api_url_override`).
- An inventory of the packages your organisation publishes (or
  namespaces you want to monitor for typosquats). This is the one
  prerequisite that matters - the monitoring is as good as the list and no better.
- Nothing else. No accounts, no credentials, no tenant-side enablement.

## Required Permissions

None. All three registries serve public read-only metadata over HTTPS
with no authentication. There is no IAM, no token, and no role to grant.

The registries do, however, ask consumers to be polite:

| Registry | Operator expectation |
| --- | --- |
| PyPI | A descriptive User-Agent and respect for `ETag`. No published rate limit (heavy polling may be throttled or banned) |
| crates.io | A descriptive User-Agent (required) and at most 1 request a second |
| Go module proxy | None published |

dfe-fetcher sends `dfe-fetcher (https://github.com/hyperi-io/dfe-fetcher)` to crates.io and `dfe-fetcher/<version>` to PyPI and the Go proxy. It sends no `ETag` conditions. Leave a private module off the list so its path never reaches the public mirror.

## Source-Side Setup

There is nothing to provision on the registry side. You can't (and needn't)
create an account or grant any access. "Source-side setup" here is
purely the inventory step:

1. List every package, crate, and module your organisation publishes to
   each public registry. Include packages that are deprecated but not
   deleted - those are prime takeover targets.

2. Optionally add high-value typosquat candidates (names one edit away
   from yours) so you are alerted if someone publishes them.

3. Use the exact registry name for each entry:
   - PyPI: the normalised project name, e.g. `scalo`.
   - crates.io: the crate name, e.g. `scalo`.
   - Go: the full module path, e.g.
     `github.com/hyperi-io/some-go-tool`.

4. Keep private Go modules OUT of the monitored list and
   cover them with `GOPRIVATE` in your build environment - the public
   proxy would fail to find them, but there is no reason to send
   their paths to a public mirror.

## dfe-fetcher Configuration

### Config File

Each source takes a list of names to monitor plus a `topic`. No field is
required, and an empty list fetches nothing.

```yaml
instance_id: "supply-chain"           # required with several sources and no aws, azure, m365 or gcp
sources:
  pypi:
    enabled: true
    packages:
      - "scalo"
      - "hyperi-ci"
    # api_url_override: "https://pypi.org"   # default
    topic: "pypi"
    # filter: 'info.yanked != false'         # hot-reloaded. A filtered record is gone, and so is one without the field

  crates_io:
    enabled: true
    crates:
      - "scalo"
    # api_url_override: "https://crates.io"   # default
    topic: "crates_io"
    # filter: 'yanked == true'                # yanked versions, drops the crate rows too. A filtered record is gone, and so is one without the field

  go_modules:
    enabled: true
    modules:
      - "github.com/hyperi-io/some-go-tool"
    # api_url_override: "https://proxy.golang.org"  # default
    topic: "go_modules"
    # filter: 'versions.size() > 0'           # hot-reloaded. A filtered record is gone, and so is one without the field
```

Field reference (identical fields across all three):

- `enabled` - turn the source on.
- `packages` (pypi) / `crates` (crates_io) / `modules` (go_modules) -
  the list of names to monitor. An empty list means the source does
  nothing.
- `api_url_override` - optional base URL, to point at an internal mirror or
  a test server. Defaults: `https://pypi.org`, `https://crates.io`,
  `https://proxy.golang.org`.
- `interval_secs` - optional, the scheduler default when unset.
- `topic` - output topic.
- `filter` - optional [CEL](https://cel.dev/) ([spec](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md)) filter, hot-reloaded.

### Environment Variables

Scalar fields follow the
`DFE_FETCHER_SOURCES__<SOURCE>__<FIELD>` pattern (double underscores):

```bash
export DFE_FETCHER_INSTANCE_ID="supply-chain"    # required with several sources and no aws, azure, m365 or gcp
export DFE_FETCHER_SOURCES__PYPI__ENABLED="true"
export DFE_FETCHER_SOURCES__PYPI__TOPIC="pypi"

export DFE_FETCHER_SOURCES__CRATES_IO__ENABLED="true"
export DFE_FETCHER_SOURCES__CRATES_IO__TOPIC="crates_io"

export DFE_FETCHER_SOURCES__GO_MODULES__ENABLED="true"
export DFE_FETCHER_SOURCES__GO_MODULES__TOPIC="go_modules"
```

The name lists (`packages`, `crates`, `modules`) are sequences and are cleanest to define in the config file. If you must set one through the environment, give the whole list as one value, e.g. `DFE_FETCHER_SOURCES__PYPI__PACKAGES="[scalo, hyperi-ci]"`. An indexed name such as `DFE_FETCHER_SOURCES__PYPI__PACKAGES__0` is read as a map and rejected at load (`sources.pypi.packages: found a map, expected a sequence`). Prefer the config file for anything more than a couple of names.

### Secrets Manager

Not applicable. These sources have no credentials, so there is no secret
to store. There is no `credential_secret` field on any of the three
registry sources.

## Verification

1. Confirm reachability with a manual request (substitute one of your
   package names):

   ```bash
   curl -s -H "User-Agent: dfe-fetcher (https://github.com/hyperi-io/dfe-fetcher)" \
     https://pypi.org/pypi/scalo/json | head -c 200

   curl -s -H "User-Agent: dfe-fetcher (https://github.com/hyperi-io/dfe-fetcher)" \
     https://crates.io/api/v1/crates/scalo | head -c 200

   curl -s https://proxy.golang.org/github.com/hyperi-io/some-go-tool/@v/list
   ```

2. Start dfe-fetcher with the sources enabled and watch the logs. Each
   source logs `unit tick complete` with its `rows` count on every tick.

3. Each profile's probe is a lightweight reachability request (PyPI root,
   crates.io `/api/v1/summary`, Go proxy root) and is healthy when the
   endpoint answers 2xx.

4. Emitted records have a name field so downstream tooling can route
   them: `_dfe_fetcher_package` (PyPI), `_dfe_fetcher_crate`
   (crates.io), `_dfe_fetcher_module` (Go). A 404 for a configured name is
   skipped, not fatal, and is not counted as an API error.

## Cost

dfe-fetcher never writes. All three registries are public, serve metadata
without credentials, and are not expected to have an additional charge.

Be a good citizen to avoid being throttled or blocked: send a descriptive
User-Agent (dfe-fetcher does this automatically), respect each
registry's published usage policy, and choose a fetch interval that matches
how quickly you need to detect a takeover rather than polling aggressively.
For very large watch lists, consider an internal mirror via
`api_url_override`.

## References

- PyPI API docs - rate limits, caching, ETag, User-Agent guidance:
  <https://docs.pypi.org/api/>
- crates.io data access policy - required User-Agent, 1 req/sec, dumps:
  <https://crates.io/data-access>
- crates.io policies:
  <https://crates.io/policies>
- Go module mirror and proxy protocol (`@v/list`, `@v/<version>.info`):
  <https://proxy.golang.org/>
- Go module services privacy (what the proxy receives, GOPRIVATE):
  <https://proxy.golang.org/privacy>
- Go module mirror launch / protocol overview:
  <https://go.dev/blog/module-mirror-launch>
