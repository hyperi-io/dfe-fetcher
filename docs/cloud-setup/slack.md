<!-- Project:   dfe-fetcher                         -->
<!-- File:      docs/cloud-setup/slack.md             -->
<!-- Purpose:   Slack cloud admin setup guide          -->
<!-- Language:  Markdown                              -->
<!--                                                  -->
<!-- License:   BUSL-1.1                          -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED           -->

# Slack Setup for dfe-fetcher

What a Slack Enterprise Grid Organization Owner needs to configure so
dfe-fetcher can read audit-log events from the Slack Audit Logs API.

## Overview

dfe-fetcher pulls organisation-wide audit events from the Slack Audit Logs
API at `https://api.slack.com/audit/v1/logs`. Each entry describes an actor,
an action, an entity and a context (the API is read-only and doesn't expose
message content). dfe-fetcher authenticates with an org-level user bearer
token (`xoxp-...`) carrying the `auditlogs:read` scope and pages through
results via the response `next_cursor`.

The source is the shipped `slack` profile
(`crates/fetcher/profiles/slack.yaml`), and the `sources.slack` block below maps
onto an instance of it at load. A 429 or 5xx is retried with backoff
(honouring `Retry-After`), a 401 or 403 ends the tick, a 2xx carrying
`ok: false` fails the tick with Slack's `error` text, and a tick that fails
doesn't advance the fetch window. A missing token is rejected at load, naming
`sources.slack`.

## Prerequisites

- A **Slack Enterprise Grid** organisation (marketed as Enterprise+).
  The Audit Logs API is not available on Free, Pro, or Business+ plans.
- The setup must be performed by an **Organization Owner** - the app must be installed at the org level and only an Org Owner sees the org install option.
- No paid add-on beyond the Enterprise Grid plan.

## Required Permissions

| Service | Object/Endpoint | Permission or Scope | Notes |
| --- | --- | --- | --- |
| Audit Logs | `audit/v1/logs` | `auditlogs:read` (User Token Scope) | The single scope that enables Audit Logs API access, org-wide |
| Org install helper | - | `users:read` (Bot Token Scope) | Not used for reads, but org-level install is often blocked without it |

The token produced is a **user token** (`xoxp-...`), not a bot token. It must
come from installing the app on the **Enterprise organization**, not on an
individual workspace - a workspace-scoped token will not authorise Audit Logs
API calls.

## Source-Side Setup

1. Create the app

   Sign in as an Org Owner and open <https://api.slack.com/apps>. Select
   **Create New App** -> **From scratch**. Name it `dfe-fetcher`, pick any
   workspace in the org as the development workspace, and select **Create
   App**.

2. Add the OAuth scopes

   In the app settings, go to **OAuth & Permissions**. Under **Scopes** ->
   **User Token Scopes**, add **`auditlogs:read`**. Under **Bot Token
   Scopes**, add **`users:read`** (needed so org-level install is permitted).

3. Add a redirect URL

   Still under **OAuth & Permissions**, add a redirect URL under **Redirect
   URLs** and save. The org install runs a standard OAuth2 flow, which
   needs at least one redirect URL.

4. Activate public distribution

   Go to **Manage Distribution**. Confirm all four checklist sections show
   green checkmarks, tick **I've reviewed and removed any hard-coded
   information**, and select **Activate Public Distribution**. This doesn't
   list the app publicly. Slack needs it before the app can be installed
   org-wide rather than in a single workspace.

5. Install at the organization level

   Start the install/OAuth flow. On the install screen, use the dropdown in
   the upper right to select the **Enterprise organization**, not a single
   workspace. If the org option is missing, confirm you are signed in as an
   Org Owner.

6. Copy the token

   After authorisation you return to **OAuth & Permissions**. Under **OAuth
   Tokens**, copy the **User OAuth Token** (starts with `xoxp-`). This is the
   value for `token` below.

   Verify the token from a shell. It is typed at the prompt and reaches curl through `--config -`. Neither the history nor the process list has it. Run `read` on its own and paste the token at the silent prompt:

   ```bash
   read -rs SLACK_TOKEN
   ```

   Then send it:

   ```bash
   printf 'header = "Authorization: Bearer %s"\n' "$SLACK_TOKEN" |
     curl -sS --config - "https://api.slack.com/audit/v1/logs?limit=1"
   ```

## dfe-fetcher Configuration

In the config file:

```yaml
sources:
  slack:
    enabled: true
    token: "xoxp-your-org-user-token"
    services:
      - name: audit_logs
        # config:
        #   action: "user_login"   # optional: filter to one action
        #   entity: "W123AB456"    # optional: ID of the user, channel, file, app or workspace acted on
        #   limit: 200             # per-page, default 200, max 1000
    topic: "slack"
    # filter: 'action != "user_login"'   # optional, hot-reloaded. A filtered record is gone, and so is one without the field
```

As environment variables, over a config file that lists the service (a source with none listed fetches nothing). This one replaces the file's list: `export DFE_FETCHER_SOURCES__SLACK__SERVICES="[{name=audit_logs}]"`:

```bash
export DFE_FETCHER_SOURCES__SLACK__ENABLED="true"
export DFE_FETCHER_SOURCES__SLACK__TOKEN="xoxp-your-org-user-token"
```

### Secrets Manager

```yaml
sources:
  slack:
    enabled: true
    credential_secret: "vault:kv/data/slack:audit_token"
    services:
      - name: audit_logs
    topic: "slack"
```

`credential_secret` takes precedence over a literal `token` and resolves to
the `xoxp-...` string. The one service is `audit_logs`.

## Verification

The profile's probe calls `/api/auth.test` with the token. Slack answers 200
either way, so `ok: false` is the refusal and is reported as a health error
carrying Slack's reason.

Smoke tests against a live Slack Enterprise org live in `crates/fetcher/tests/e2e/smoke_remote.rs` and are `#[ignore]`d by default. They read `SLACK_AUDIT_TOKEN` (required) from the environment, with `.env-cloud` and then `.env` at the repo root loaded over it:

```bash
cargo nextest run -p dfe-fetcher --test e2e --run-ignored only slack_
```

Common failure modes:

- `not_authed` / `invalid_auth` - token is wrong, revoked, or expired.
- `feature_not_enabled` or empty data - app was installed on a workspace
  rather than the org. Reinstall at the org level.
- `not_allowed_token_type` - a bot token was supplied, and the Audit Logs API
  needs the `xoxp-` user token.
- HTTP 429 - rate limited. The endpoint is Tier 3 (about 50 calls/min).
  dfe-fetcher retries with backoff and `Retry-After` up to the profile's
  policy, and polls on the configured interval. A window past 50 pages is
  read again in halves inside the same tick, down to one second, and nothing but a
  one-second window past the ceiling fails the tick, so no event is skipped.

## Cost

dfe-fetcher never writes. The Audit Logs API adds no separate charge, but it
needs Slack Enterprise Grid, which is a paid plan. Standard
API rate limits apply. Confirm any cost implications against your Slack
plan.

## References

- Using the Audit Logs API: <https://docs.slack.dev/admins/audit-logs-api/>
- `auditlogs:read` scope: <https://docs.slack.dev/reference/scopes/auditlogs.read/>
- Audit logs overview (admin help): <https://slack.com/help/articles/360000394286-Audit-logs-in-Slack>
- Slack rate limits: <https://docs.slack.dev/apis/web-api/rate-limits/>
