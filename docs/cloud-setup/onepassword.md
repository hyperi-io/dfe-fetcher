<!-- Project:   dfe-fetcher                         -->
<!-- File:      docs/cloud-setup/onepassword.md       -->
<!-- Purpose:   1Password cloud admin setup guide      -->
<!-- Language:  Markdown                              -->
<!--                                                  -->
<!-- License:   BUSL-1.1                          -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED           -->

# 1Password Setup for dfe-fetcher

What a 1Password account owner or administrator needs to configure so
dfe-fetcher can read activity from the 1Password Events Reporting API.

## Overview

dfe-fetcher pulls three event streams from the 1Password Events Reporting
(Events) API: sign-in attempts, item usages, and audit events (changes to
vaults, groups, users, and similar account-management actions). The API is
poll-only - there are no outbound webhooks. dfe-fetcher authenticates with a
single bearer JSON Web Token (JWT) issued from the 1Password admin console
and POSTs a time-window / cursor body to each `/api/v2/*` endpoint.

The source is the shipped `onepassword` profile (`crates/fetcher/profiles/onepassword.yaml`) and the `sources.onepassword` block below maps onto an instance of it at load. The first call of a window has the window and the `limit`. Every later call has the returned `cursor` alone and `has_more: false` ends the sequence. A window that runs past 50 pages is read again in halves inside the same tick (down to one second), so a row can arrive twice. A one-second window that still runs past 50 pages fails the tick. A missing token or an unknown service name is rejected at load, naming `sources.onepassword`.

A 429 or 5xx is retried with backoff (honouring `Retry-After`). A 401 or 403 is not retried inside the tick and holds back that service alone. It asks for the same window next tick while the others read on.

## Prerequisites

- A **1Password Business** account (Events Reporting is a Business-tier
  feature, not available on Teams Starter, Families, or Individual).
  1Password Enterprise qualifies as well.
- The person doing this setup must be an account **owner or administrator**.
- No paid add-on beyond the Business subscription. Events Reporting and
  Events API access are included.

## Required Permissions

The token is scoped per integration to a set of event types. dfe-fetcher
needs a single token that can read all three streams it polls.

| Endpoint | Event type | Holds |
| --- | --- | --- |
| `/api/v2/signinattempts` | Sign-in attempts | Failed and successful sign-ins, with location/device detail |
| `/api/v2/itemusages` | Item usages | Item view/copy/edit events in shared vaults |
| `/api/v2/auditevents` | Audit events | Vault/group/user/account administration changes |

The token is **read-only** by design - the Events API exposes no write
operations. When issuing the token, select (do not deselect) all three event
features above. To change which event types a token can read, you must issue
another token. You can't edit an existing one.

## Source-Side Setup

1. Confirm Events Reporting is available

   Sign in at your account URL (for example `https://my.1password.com`) as an
   owner or administrator. The host in that URL is your region - note it down,
   you need it for the base URL in step 4 (`1password.com` = US,
   `ent.1password.com` = US Enterprise, `1password.ca` = Canada,
   `1password.eu` = EU).

2. Create the Events Reporting integration

   Select **Integrations** in the sidebar. Under **Events Reporting**, pick
   your SIEM if one is listed, or choose **Other** to build a custom client
   (dfe-fetcher is a custom client). Enter a name such as `dfe-fetcher`, then
   select **Add Integration**.

3. Issue a bearer token

   Enter a token name (for example `dfe-fetcher`), choose an expiry, and make
   sure **Sign-in attempts**, **Item usages**, and **Audit events** are all
   selected. Select **Issue Token**, then copy the JWT (it is shown once -
   save it to a vault). This is the value for `token` below.

   CLI alternative (needs the 1Password CLI signed in to a Business
   account):

   ```bash
   op events-api create dfe-fetcher \
     --features signinattempts,itemusages,auditevents \
     --expires-in 0   # 0 = never expires; set a duration like 8760h otherwise
   ```

4. Note your regional base URL

   The default is the US host. Override it when your account is hosted elsewhere:

   | Account hosted on | Base URL |
   | --- | --- |
   | `1password.com` (default) | `https://events.1password.com` |
   | `ent.1password.com` | `https://events.ent.1password.com` |
   | `1password.ca` | `https://events.1password.ca` |
   | `1password.eu` | `https://events.1password.eu` |

## dfe-fetcher Configuration

In the config file:

```yaml
sources:
  onepassword:
    enabled: true
    token: "your-events-reporting-bearer-jwt"
    # api_url_override: "https://events.1password.eu"   # only if not US
    services:
      - name: signin_attempts     # /api/v2/signinattempts
      - name: item_usages         # /api/v2/itemusages
      - name: audit_events        # /api/v2/auditevents
    topic: "onepassword"
    # filter: 'category != "success"'   # optional, hot-reloaded, drops successful sign-ins. For a block that lists `signin_attempts` alone: item usages and audit events have no `category`, so it drops them all
```

As variables, over a config file that lists services. A source with none listed fetches nothing.

```bash
# Replaces the file's list:
# export DFE_FETCHER_SOURCES__ONEPASSWORD__SERVICES="[{name=signin_attempts},{name=item_usages},{name=audit_events}]"
export DFE_FETCHER_SOURCES__ONEPASSWORD__ENABLED="true"
export DFE_FETCHER_SOURCES__ONEPASSWORD__TOKEN="your-events-reporting-bearer-jwt"
# Outside the US:
export DFE_FETCHER_SOURCES__ONEPASSWORD__API_URL_OVERRIDE="https://events.1password.eu"
```

### Secrets Manager

Keep the token out of the config file by resolving it from a secret store:

```yaml
sources:
  onepassword:
    enabled: true
    credential_secret: "vault:kv/data/onepassword:events_token"
    services:
      - name: signin_attempts
      - name: item_usages
      - name: audit_events
    topic: "onepassword"
```

`credential_secret` takes precedence over a literal `token`, and it resolves to
the bearer JWT string. The one configurable service-side key is `limit`
(page size, default 100, max 1000).

## Verification

The profile's probe calls `/api/auth/introspect` with the token (this doesn't consume any per-endpoint event budget) and is healthy on a 2xx.

Smoke tests against a live 1Password account live in `crates/fetcher/tests/e2e/smoke_remote.rs` and are `#[ignore]`d by default. They read `ONEPASSWORD_EVENTS_TOKEN` (required) and `ONEPASSWORD_API_BASE` (optional regional override) from the environment, with `.env-cloud` and then `.env` at the repo root loaded over it:

```bash
cargo nextest run -p dfe-fetcher --test e2e --run-ignored only onepassword_
```

Common failure modes:

- 401 / health check fails - token revoked, expired, or wrong region
  base URL.
- Empty results - the time window had no matching events. Sign-in
  attempts and item usages are sparse on small tenants.
- 403 on one endpoint alone - the token was issued without that event
  feature. Issue another token with all three selected.

## Cost

dfe-fetcher never writes. Events Reporting and Events API reads add no separate
charge, but access may require a paid 1Password plan (Business or
equivalent with Events Reporting). Fair-use rate limits apply. Confirm any
cost implications against your 1Password plan.

## References

- 1Password Events Reporting setup: <https://support.1password.com/events-reporting/>
- About the Events API: <https://developer.1password.com/docs/events-api/introduction/>
- Servers and base URLs (regional hosts): <https://developer.1password.com/docs/events-api/servers/>
- Events API reference (endpoints, rate limits): <https://developer.1password.com/docs/events-api/reference/>
- 1Password CLI events-api command: <https://developer.1password.com/docs/cli/reference/management-commands/events-api/>
