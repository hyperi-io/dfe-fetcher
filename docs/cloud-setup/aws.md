<!-- Project:   dfe-fetcher                         -->
<!-- File:      docs/cloud-setup/aws.md              -->
<!-- Purpose:   AWS cloud admin setup guide           -->
<!-- Language:  Markdown                              -->
<!--                                                  -->
<!-- License:   BUSL-1.1                          -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED           -->

# AWS Setup for dfe-fetcher

What a cloud administrator configures so dfe-fetcher can pull security and
operational data from AWS.

## Overview

dfe-fetcher polls AWS service APIs on an interval and hands each record to the DFE pipeline over Kafka or gRPC. It supports these AWS services: CloudTrail (management-event audit trail), GuardDuty (threat-detection findings), SecurityHub (aggregated security findings), Config (rule evaluations), CloudWatch Logs (log events), CloudWatch Metrics (monitoring data, emitted as JSON or OTLP), Inspector (Inspector v2 vulnerability findings), and Health (AWS Health events). All access is read-only: dfe-fetcher never writes, modifies, or deletes resources. Requests are direct AWS REST/JSON API calls signed with SigV4, not the AWS SDK. Authentication is a static access key pair, inline or from a secrets manager, which may assume a role (see Cross-Account Access).

The source is the shipped `aws` profile (`crates/fetcher/profiles/aws.yaml`) and the `sources.aws` block below maps onto an instance of it at load. Every unit is a separate AWS service signed for that service in the configured region (Health is region-locked to `us-east-1`). Every list pages on the token the API documents.

A 429, a 5xx or a 400 `ThrottlingException` is retried with backoff (honouring `Retry-After`). A call the key has no permission for is not retried inside the tick and holds back that service alone. It keeps its position while the others read on. The health check is STS `GetCallerIdentity` (the one call every key may make).

A CloudTrail row is the event itself (`eventName`, `eventTime`, `userIdentity` at the top), the format CloudTrail delivers to S3. `LookupEvents` wraps each event as a JSON string beside its lookup fields, and the fetcher lifts the event out of it. A record with a `CloudTrailEvent` that is not a JSON object lands as the lookup record with the reason under `_dfe_fetcher_parse_error`, so the tick goes on and the record isn't lost. A `filter` on this unit therefore names event fields (`eventName`), not lookup fields (`EventName`).

A field AWS sends as JSON text in a CloudTrail, GuardDuty or Config row (`requestParameters.policyDocument`, `service.additionalInfo.value`, `InputParameters`) lands as that text whatever `unwrap_nested_json` says, because Sigma and Elastic rules match it as text or Elastic's pipeline parses it.

## Prerequisites

- An AWS account with the services you intend to fetch enabled
  (GuardDuty, SecurityHub, Config recording, and Inspector v2 must be turned
  on tenant-side or their APIs return nothing or reject the call).
- An IAM user (or role) for dfe-fetcher, plus permission to create it.
- AWS CLI v2 authenticated (SSO or a profile) if using the manual or OpenTofu
  paths.
- Cost flags: dfe-fetcher reads and never writes, but some capabilities here may have a
  cost depending on your AWS plan. The Health API needs a paid support
  plan (lesser tiers answer `SubscriptionRequiredException`), and services
  such as Inspector v2 may cost extra when enabled. See the Cost
  section.

## Required Permissions

Grant the actions for the services you configure, and no others. The policy
below uses `"Resource": "*"`, though `logs:FilterLogEvents` can be scoped to a
log group ARN, and `securityhub:GetFindings` and
`config:GetComplianceDetailsByConfigRule` to a hub or rule ARN. The health
check's `sts:GetCallerIdentity` needs no permission.

| Service | IAM Actions | Notes |
| --- | --- | --- |
| CloudTrail | `cloudtrail:LookupEvents` (or managed policy `AWSCloudTrail_ReadOnlyAccess`) | `LookupEvents` covers the last 90 days of management events |
| GuardDuty | `guardduty:ListDetectors`, `guardduty:ListFindings`, `guardduty:GetFindings` | One detector per region. The fetcher walks all detectors and looks findings up under the detector that listed them |
| SecurityHub | `securityhub:GetFindings` | Needs SecurityHub enabled in the account. Fetches every finding with a record changed in the window, in any workflow status, so a finding's resolution arrives as an update. The `workflow_status` knob narrows it |
| Config | `config:DescribeConfigRules`, `config:GetComplianceDetailsByConfigRule` | Needs AWS Config recording and at least one rule in the account that no AWS service made |
| CloudWatch Logs | `logs:FilterLogEvents` | Per-service config must set `log_group_name`. Each event has `logGroupName` and `awsRegion` from the call, and `awsAccountId` when the connection sets `assume_role_arn` (the role's account) |
| CloudWatch Metrics | `cloudwatch:ListMetrics`, `cloudwatch:GetMetricData` | Per-service config must set `namespaces` |
| Inspector | `inspector2:ListFindings` (or managed policy `AmazonInspector2ReadOnlyAccess`) | Inspector v2, which returns empty unless enabled tenant-side |
| Health | `health:DescribeEvents` | Needs Business / Enterprise On-Ramp / Enterprise Support tier |

<details><summary>The least-privilege policy for every service</summary>

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "CloudTrailRead",
      "Effect": "Allow",
      "Action": [
        "cloudtrail:LookupEvents"
      ],
      "Resource": "*"
    },
    {
      "Sid": "GuardDutyRead",
      "Effect": "Allow",
      "Action": [
        "guardduty:ListDetectors",
        "guardduty:ListFindings",
        "guardduty:GetFindings"
      ],
      "Resource": "*"
    },
    {
      "Sid": "SecurityHubRead",
      "Effect": "Allow",
      "Action": [
        "securityhub:GetFindings"
      ],
      "Resource": "*"
    },
    {
      "Sid": "ConfigRead",
      "Effect": "Allow",
      "Action": [
        "config:DescribeConfigRules",
        "config:GetComplianceDetailsByConfigRule"
      ],
      "Resource": "*"
    },
    {
      "Sid": "CloudWatchLogsRead",
      "Effect": "Allow",
      "Action": [
        "logs:FilterLogEvents"
      ],
      "Resource": "*"
    },
    {
      "Sid": "CloudWatchMetricsRead",
      "Effect": "Allow",
      "Action": [
        "cloudwatch:ListMetrics",
        "cloudwatch:GetMetricData"
      ],
      "Resource": "*"
    },
    {
      "Sid": "InspectorRead",
      "Effect": "Allow",
      "Action": [
        "inspector2:ListFindings"
      ],
      "Resource": "*"
    },
    {
      "Sid": "HealthRead",
      "Effect": "Allow",
      "Action": [
        "health:DescribeEvents"
      ],
      "Resource": "*"
    }
  ]
}
```

</details>

## Source-Side Setup

### OpenTofu (Automated)

The test infrastructure is defined in
[`infra/test/main.tf`](../../infra/test/main.tf) (AWS section). It
provisions an IAM user `dfe-fetcher-test`, attaches the
`AWSCloudTrail_ReadOnlyAccess` managed policy, adds an inline policy with
CloudWatch Logs and Metrics read actions, and creates an access key.

```bash
cd infra/test
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars - set aws_profile, azure_subscription_id and gcp_project_id. One apply provisions AWS, Azure, M365 and GCP, so az and gcloud must be signed in as well.
tofu init
tofu apply
tofu output -json | python3 gen-env.py > ../../.env
```

The module provisions CloudTrail and CloudWatch permissions and no others. For
GuardDuty, SecurityHub, Config, Inspector, or Health, attach additional
statements to the inline policy (see the Required Permissions table) or
extend the module.

### Manual Setup

If you prefer not to use OpenTofu:

1. Create the IAM user.

   ```bash
   aws iam create-user --user-name dfe-fetcher
   ```

2. Attach the managed policy for CloudTrail.

   ```bash
   aws iam attach-user-policy \
     --user-name dfe-fetcher \
     --policy-arn arn:aws:iam::aws:policy/AWSCloudTrail_ReadOnlyAccess
   ```

3. Create an inline policy for the other services. Save the JSON above (or
   a subset) to `policy.json`, removing statements for services you do not
   need.

   ```bash
   aws iam put-user-policy \
     --user-name dfe-fetcher \
     --policy-name dfe-fetcher-readonly \
     --policy-document file://policy.json
   ```

4. Generate an access key.

   ```bash
   aws iam create-access-key --user-name dfe-fetcher
   ```

5. Configure dfe-fetcher (see below).

### Cross-Account Access

Set `assume_role_arn` to an IAM role ARN and the fetcher signs with that role
instead of the key it is given: it calls STS `AssumeRole` once per connection
(on the regional STS endpoint of the region the first signed request uses,
which is `us-east-1` when the Health unit signs first, session name
`dfe-fetcher`), keeps the session credentials until shortly before they
expire, then assumes the role again, and every signed request has the
session token in `x-amz-security-token`.

The key's principal needs
`sts:AssumeRole` on the role, and the role's trust policy must name that
principal. The role then needs the read permissions listed above, not the
key. A role in another partition (GovCloud, China) is checked against the
connection's region when it is first assumed.

Without `assume_role_arn` the fetcher signs with the static key pair. A
second account can be read either way: a role in that account assumed by
this key, or a read-only user and key in that account added as a second
entry under `connections` (below) or as a second `sources.rest` instance of
the `aws` profile.

## dfe-fetcher Configuration

The AWS source config fields are: `enabled`, `region`, `access_key_id`,
`secret_access_key`, `assume_role_arn`, `credential_secret`,
`interval_secs`, `services`, `connections`, `topic`, `endpoint_override`,
`filter`. Each service entry is `{ name, config }`.
Valid `name` values are `cloudtrail`, `guardduty`, `securityhub`, `config`,
`cloudwatch_logs`, `cloudwatch_metrics`, `inspector`, `health`. A missing
key, an unknown service, `cloudwatch_logs` without `log_group_name`,
`cloudwatch_metrics` without `namespaces`, or a `securityhub`
`workflow_status` other than `NEW`, `NOTIFIED`, `RESOLVED` or `SUPPRESSED` is
rejected at load, naming `sources.aws`.

### Config File

```yaml
sources:
  aws:
    enabled: true
    region: "ap-southeast-2"
    access_key_id: "AKIA..."
    secret_access_key: "wJalrXUtnFEMI..."
    # interval_secs: 300            # override scheduler default
    services:
      - name: cloudtrail
      - name: guardduty
      - name: securityhub
        # config:
        #   workflow_status: ["NEW", "RESOLVED"]   # every status unless set
      - name: config
      - name: cloudwatch_logs
        config:
          log_group_name: "/aws/vpc/flowlogs"   # required
          # filter_pattern: ""                   # optional
      - name: cloudwatch_metrics
        config:
          namespaces: ["AWS/EC2"]                # required
          # metric_names: ["CPUUtilization"]     # optional; narrows ListMetrics on the API
          # period_secs: 300
          # stat: "Average"
          # output_format: "json"                # "json" (default) or "otlp"
      - name: inspector
        config:
          max_results: 100                       # per page, max 100
      - name: health
        config:
          max_results: 100                       # per page, max 100
    topic: "aws"
    # filter: 'eventName != "ConsoleLogin"'      # CEL, hot-reloaded. A filtered record is gone, and so is one without the field
    # connections:                               # several accounts from one block
    #   - id: aws-acct-123
    #     region: us-east-1
    #     credential_secret: "vault:kv/data/aws-acct-123:credentials"
```

Notes: `inspector` calls the Inspector v2 REST API (`inspector2`), and
`health` is region-locked to `us-east-1` regardless of the configured
`region`. [AWS Config Evaluations](#aws-config-evaluations) covers `config`.

Elastic's CloudWatch metrics and AWS Health pipelines read fields Metricbeat builds (`aws.dimensions`, `aws.awshealth.end_time`). A `health` row is AWS's own record and the fetcher builds a `cloudwatch_metrics` row, so those pipelines fill no field on either.

In the default `json` output a `cloudwatch_metrics` row is one data point: `namespace`, `metric_name`, `dimensions`, `unit`, `timestamp`, `value` and `stat`.

A CloudWatch metric that AWS answers with `InternalError` or `Forbidden` fails the whole `cloudwatch_metrics` unit for that tick and the next tick asks again. Narrow `metric_names` to leave out one that never completes.

Pattern: `DFE_FETCHER_SOURCES__AWS__<FIELD>` (double underscores).

```bash
export DFE_FETCHER_SOURCES__AWS__ENABLED="true"
export DFE_FETCHER_SOURCES__AWS__REGION="ap-southeast-2"
export DFE_FETCHER_SOURCES__AWS__ACCESS_KEY_ID="AKIA..."
export DFE_FETCHER_SOURCES__AWS__SECRET_ACCESS_KEY="wJalrXUtnFEMI..."
```

### Secrets Manager

`credential_secret` resolves from the secrets manager. Format is `vault:<mount>/<path>:<key>`, e.g. `vault:kv/data/aws:credentials`: the first segment is the KV v2 mount, and a `data` segment after it is optional and ignored. A path with no `/` at all is read under the default `secret` mount. Individual `access_key_id` / `secret_access_key` values may be `env:` or `vault:` prefixed. Credentials are resolved once per instance, not per API call.

```yaml
sources:
  aws:
    enabled: true
    region: "ap-southeast-2"
    credential_secret: "vault:kv/data/dfe/aws:credentials"
    services:
      - name: cloudtrail
      - name: guardduty
    topic: "aws"
```

The vault secret must be JSON with these keys (PascalCase `AccessKeyId` /
`SecretAccessKey` are accepted as well):

```json
{
  "access_key_id": "AKIA...",
  "secret_access_key": "wJalrXUtnFEMI..."
}
```

## AWS Config Evaluations

`config` lists the account's Config rules with `DescribeConfigRules` and reads each one's evaluations with `GetComplianceDetailsByConfigRule`. A row is one evaluation: the resource, its `ComplianceType` and the times, with the rule under `ConfigRuleInfo`. That is the row Elastic's `aws.config` pipeline reads. The API has no time filter, so every tick lands the current result of every rule and resource, up to 100,000 results a rule. A rule with more fails the unit once the other rules are read: a warning names the rule and `dfe_fetcher_pages_truncated_total` counts it.

A rule another AWS service made (`CreatedBy` is set, as Security Hub's are) is skipped, because AWS answers `AccessDeniedException` for its evaluations. A rule deleted since the listing (`NoSuchConfigRuleException`) is passed over with a warning and counted in `dfe_fetcher_lookups_refused_total`. Any other rejection fails the unit, because an expired credential and a denied action both leave the rules after it unread. So does a tick where every rule was deleted.

`config` runs last because it is the slowest service. It sends 1 request a second, as AWS publishes no rate for `GetComplianceDetailsByConfigRule`. One tick takes at least a second for each rule and for each further 100 results. An account can have 1,000 rules. The other services wait for it and their next window covers the time it took. They arrive late but complete.

To poll the other services at their usual interval, take `config` out of `sources.aws.services` and give it an instance of its own. An instance runs every service of the profile. Switch the others off:

```yaml
sources:
  rest:
    aws_config:
      enabled: true
      profile: aws
      topic: "aws"
      interval_secs: 21600
      auth:
        mode: sigv4
        access_key_id: "env:AWS_ACCESS_KEY_ID"
        secret_access_key: "env:AWS_SECRET_ACCESS_KEY"
        # assume_role_arn: "arn:aws:iam::123456789012:role/dfe-reader"  # carry it over when the block sets one
      vars: { region: "ap-southeast-2" }
      units:
        cloudtrail: { enabled: false }
        guardduty: { enabled: false }
        securityhub: { enabled: false }
        cloudwatch_logs: { enabled: false }
        cloudwatch_metrics: { enabled: false }
        inspector: { enabled: false }
        health: { enabled: false }
```

Its rows are tagged `aws_config.config` instead of `aws.config`. The `sources.aws` `filter` doesn't apply to them.

Raw resource configuration (`SelectResourceConfig`) isn't fetched.

## Verification

1. Credential check. The profile's probe calls STS `GetCallerIdentity` with
   the signed key, so a healthy result proves the key pair is valid and the
   signature is accepted, not that any service permission is granted.
   Exercise it via the env-gated smoke test:

   ```bash
   cargo nextest run -p dfe-fetcher --test e2e --run-ignored only aws_health_check
   ```

2. Live fetch tests. The env-gated tests in [`crates/fetcher/tests/e2e/smoke_remote.rs`](../../crates/fetcher/tests/e2e/smoke_remote.rs) hit live AWS APIs. They are `#[ignore]` by default and read credentials from the environment, with `.env-cloud` and then `.env` at the repo root loaded over it: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` (optional, `ap-southeast-2` by default) and `AWS_CLOUDWATCH_LOG_GROUP` (optional). A refusal fails its test rather than passing with zero records, and `aws_fetch_config` also fails in an account with no rule of its own that has an evaluation.

   ```bash
   cargo nextest run -p dfe-fetcher --test e2e --run-ignored only aws_
   ```

3. Common failures.
   - `403 / SignatureDoesNotMatch`: clock skew or wrong secret key.
   - Empty results from GuardDuty / SecurityHub / Inspector: the service is
     not enabled, or there is no detector / scan target. This is normal on a
     fresh account.
   - `AccessDeniedException` on Config: `config:DescribeConfigRules` or `config:GetComplianceDetailsByConfigRule` is not granted.
   - No rows from Config: the account has no rule of its own (a rule an AWS service made is skipped), or AWS Config isn't recording in the region.
   - `SubscriptionRequiredException` on Health: account is below Business
     support tier.
   - ``sources.aws: `cloudwatch_logs log_group_name` is required`` or ``sources.aws: `cloudwatch_metrics` needs `namespaces` in its config``: the per-service `config` block is missing a required key, and the config is rejected at load.

## Cost

dfe-fetcher never writes. It never enables services or creates trails, log
groups, detectors, or recorders. The core read paths generally have no
additional charge, but some capabilities here may have a cost depending on
your AWS plan and what is enabled - for example the Health programmatic API
needs a paid support plan, and services such as Inspector or Config are
billed when enabled. Confirm any cost implications against your AWS
agreement.

## References

- AWS managed policy AWSCloudTrail_ReadOnlyAccess: <https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AWSCloudTrail_ReadOnlyAccess.html>
- CloudTrail LookupEvents (90-day window): <https://docs.aws.amazon.com/awscloudtrail/latest/APIReference/API_LookupEvents.html>
- AWS Config DescribeConfigRules: <https://docs.aws.amazon.com/config/latest/APIReference/API_DescribeConfigRules.html>
- AWS Config GetComplianceDetailsByConfigRule: <https://docs.aws.amazon.com/config/latest/APIReference/API_GetComplianceDetailsByConfigRule.html>
- GuardDuty ListFindings / GetFindings: <https://docs.aws.amazon.com/guardduty/latest/APIReference/API_ListFindings.html>
- Amazon Inspector2 IAM actions: <https://docs.aws.amazon.com/service-authorization/latest/reference/list_inspector2.html>
- Amazon Inspector managed policies: <https://docs.aws.amazon.com/inspector/latest/user/security-iam-awsmanpol.html>
- AWS Health IAM policy examples and the DescribeEvents API: <https://docs.aws.amazon.com/health/latest/ug/security_iam_id-based-policy-examples.html>, <https://docs.aws.amazon.com/health/latest/APIReference/API_DescribeEvents.html>
