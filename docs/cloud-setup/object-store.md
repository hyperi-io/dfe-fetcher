<!-- Project:   dfe-fetcher                         -->
<!-- File:      docs/cloud-setup/object-store.md     -->
<!-- Purpose:   Object-store source family setup guide -->
<!-- Language:  Markdown                              -->
<!--                                                  -->
<!-- License:   BUSL-1.1                          -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED           -->

# Object Store Setup for dfe-fetcher

What a cloud administrator needs to configure so dfe-fetcher can read log
objects (gzipped JSON lines, text and similar) that cloud services drop into a
storage bucket.

## Overview

Many cloud services do not expose an API for their logs - they only
deliver them as objects into a bucket. The `object_store` source family
polls bucket prefixes for new objects, decodes them (gzip aware), and
emits one record per line. Typical feeds:

- AWS WAF logs -> S3 (`json_gz`), to a bucket named `aws-waf-logs-*`
- AWS GuardDuty findings export -> S3 (`json_gz`)
- AWS VPC Flow Logs -> S3 (`text_gz`)

CloudTrail's log files aren't one of them. Each is a single JSON document with its events in a `Records` array, which no format here splits. Read CloudTrail through the [`aws` source](aws.md).

Each backend entry names its `provider`. The one provider is `s3`: SigV4-signed
ListObjectsV2 + GetObject, tested live. It also works against S3-compatible
stores (MinIO, Cloudflare R2, Backblaze B2) via `endpoint_override`. A `gcs` or
`azure_blob` entry is an unknown provider and fails the config at load.

## How a Prefix Is Read

The S3 backend runs on the shipped `object_store` profile (`crates/fetcher/profiles/object_store.yaml`), and the `sources.object_store` block below maps onto one instance of it at load, one unit per prefix.

The highest `last_modified` (and key) a tick delivered is the prefix's checkpoint, committed once the prefix's whole tick is delivered, and the next listing starts there. An object is read once while ticks succeed.

Delivery is at least once. A tick that fails partway or crashes before the commit commits nothing, so the next one reads its objects again. A consumer that counts records dedupes on every field except `_timestamp_fetcher` and `_timestamp_received`. Identical lines in one object then count once.

The one exception is a record the transport can never take. It's [dead-lettered or dropped](../delivery.md) and the checkpoint moves past it.

A first tick, with no checkpoint, starts at the start of the scheduler's window: `cursor.default_window_hours` back (one hour by default, or one fetch interval if that is longer), so objects already older than that are never read. A prefix that finds nothing keeps that start. A rejected listing (401 or 403) fails that prefix's tick and the other prefixes still run. An object that keeps failing is retried per the profile's policy and then fails the prefix's tick, so the checkpoint never advances past it.

Supported object formats: `json_gz`, `jsonl`, `json`, `xml`, `text_gz`, `text`. A field with JSON text in it lands as that text from the three JSON formats whatever `unwrap_nested_json` says.

Each tick walks the prefix's whole listing (1000 keys a page) and reads at most 1000 objects, oldest first. The remainder waits for the next tick and the prefix's window stays where it was. A listing past 1000 pages fails the unit, so narrow the prefix.

One S3 backend per block: a second bucket account runs as a `sources.rest` instance of the `object_store` profile with its own key pair.

## Prerequisites

For the live S3 backend:

- An S3 bucket (or S3-compatible store) that already receives log objects
  from the producing service. dfe-fetcher doesn't provision delivery -
  see Source-Side Setup for links on configuring each producer.
- An IAM user with read-only access to the bucket and prefixes you intend
  to poll.
- Static AWS access keys for that user (or a vault secret holding them).
  The S3 backend authenticates with SigV4 static credentials, resolved once
  per instance.
- The bucket region (used for SigV4 signing and endpoint construction).

## Required Permissions

### S3

Minimal read-only access. `s3:ListBucket` is a bucket-level action and
targets the bare bucket ARN, and `s3:GetObject` is an object-level action and
targets the `/*` object ARN. Pointing both at `/*` is the most common
mistake - `ListBucket` then silently fails.

| Action | Resource ARN | Why |
| --- | --- | --- |
| `s3:ListBucket` | `arn:aws:s3:::aws-waf-logs-example` | List object keys + last-modified under each prefix |
| `s3:ListBucketMultipartUploads` | `arn:aws:s3:::aws-waf-logs-example` | Hold the listing behind uploads still in progress (see Multipart Uploads) |
| `s3:GetObject` | `arn:aws:s3:::aws-waf-logs-example/*` | Download each object body |
| `kms:Decrypt` | the export's KMS key | Objects encrypted with your key, as every GuardDuty export is |

All actions are read-only. For cross-account delivery buckets, the bucket policy on the
target bucket must also allow the fetcher principal.

### Multipart Uploads

S3 lists an object written by multipart upload under the time the upload BEGAN, not when it completed. A large object can land behind newer ones the fetcher has already read, and a checkpoint alone would skip it. So before each listing the fetcher calls `ListMultipartUploads` on the prefix and reads nothing modified at or after the start of the oldest upload still in progress.

Without `s3:ListBucketMultipartUploads` (a 403), or on a store that doesn't support the call, the fetcher logs one warning per prefix naming the permission and falls back to `settle_secs`: only objects older than that many seconds are read. The default is 300, one default fetch interval. An upload that takes longer than `settle_secs` can still be skipped on that path, so grant the permission or raise `settle_secs` past your longest upload.

An upload that is never completed or aborted holds its prefix until it goes, and the fetcher warns once it has held for a day. Add an `AbortIncompleteMultipartUpload` lifecycle rule to the bucket so abandoned uploads are removed.

MinIO lists a completed multipart object under its completion time, so this case doesn't arise there, and the hold only delays objects written while an upload runs.

## Source-Side Setup

dfe-fetcher reads whatever a producing service has already delivered. You
must configure the producer to deliver into the bucket, then point a
prefix at it.

1. Confirm (or enable) log delivery to the bucket. Common producers:

   - VPC Flow Logs to S3: publish flow logs to an S3 bucket. See
     <https://docs.aws.amazon.com/vpc/latest/userguide/flow-logs-s3.html>
   - AWS WAF logs to S3: enable logging on the web ACL with an S3
     destination. See
     <https://docs.aws.amazon.com/waf/latest/developerguide/logging-s3.html>

2. Note the exact key prefix each producer writes under. The prefix is
   what dfe-fetcher polls, and getting it wrong yields zero records.

3. Note the object format. WAF logs and GuardDuty exports are gzipped JSON lines -> use `json_gz`. VPC Flow Logs are gzipped text, one flow a line with a header line naming the fields -> use `text_gz`. Parquet flow logs aren't read.

4. Create the read-only IAM identity (see S3 manual setup below) and
   confirm it can list and read the prefix.

### S3 manual IAM setup

1. Create the IAM user:

   ```bash
   aws iam create-user --user-name dfe-fetcher-s3-reader
   ```

2. Attach the least-privilege read-only policy (save as `policy.json`):

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [
       {
         "Sid": "ListLogBucket",
         "Effect": "Allow",
         "Action": ["s3:ListBucket"],
         "Resource": ["arn:aws:s3:::aws-waf-logs-example"]
       },
       {
         "Sid": "ListLogBucketUploads",
         "Effect": "Allow",
         "Action": ["s3:ListBucketMultipartUploads"],
         "Resource": ["arn:aws:s3:::aws-waf-logs-example"]
       },
       {
         "Sid": "GetLogObjects",
         "Effect": "Allow",
         "Action": ["s3:GetObject"],
         "Resource": ["arn:aws:s3:::aws-waf-logs-example/*"]
       }
     ]
   }
   ```

   ```bash
   aws iam put-user-policy \
     --user-name dfe-fetcher-s3-reader \
     --policy-name dfe-fetcher-s3-readonly \
     --policy-document file://policy.json
   ```

   To restrict to a single prefix, narrow the `GetObject` resource to
   `arn:aws:s3:::aws-waf-logs-example/AWSLogs/123456789012/vpcflowlogs/*` and add
   an `s3:prefix` condition to the `ListLogBucket` statement alone. AWS has no
   such condition for `s3:ListBucketMultipartUploads`, so on that statement it
   would deny the call. For objects encrypted with your KMS key, add a statement
   allowing `kms:Decrypt` on the key's ARN.

3. Generate an access key:

   ```bash
   aws iam create-access-key --user-name dfe-fetcher-s3-reader
   ```

## dfe-fetcher Configuration

### Config File

S3 backend. Each backend lists buckets, and each bucket lists prefixes
with a `format` and a `source_tag`. Records are tagged
`object_store.<source_tag>`.

```yaml
sources:
  object_store:
    enabled: true
    topic: "object_store"
    # filter: '_dfe_fetcher_object.bucket == "aws-waf-logs-example"'  # hot-reloaded. A filtered record is gone, and so is one without the field
    backends:
      - provider: s3
        region: "ap-southeast-2"
        access_key_id: "AKIA..."
        secret_access_key: "wJalrXUtnFEMI..."
        # endpoint_override: "http://localhost:9000"  # MinIO / R2 / B2
        buckets:
          - bucket: "aws-waf-logs-example"
            prefixes:
              - prefix: "AWSLogs/123456789012/WAFLogs/ap-southeast-2/"
                format: json_gz
                source_tag: "aws_waf"
                # topic: "waf"          # optional per-prefix topic override
              - prefix: "AWSLogs/123456789012/vpcflowlogs/"
                format: text_gz
                source_tag: "aws_vpc_flow"
```

Field reference (S3 backend):

| Field | Meaning |
| --- | --- |
| `provider` | `s3` |
| `region` | AWS region for SigV4 signing and endpoint construction |
| `access_key_id`, `secret_access_key` | Static credentials, each an inline value, an `env:VAR` spec, or a `vault:` spec |
| `endpoint_override` | Optional, for MinIO, R2, B2, or VPC endpoints |
| `credential_secret` | Optional vault spec holding both keys as JSON (see Secrets Manager below). Wins over the inline key fields |
| `settle_secs` | Optional, default 300. How old an object must be before it is read, used only where `ListMultipartUploads` is rejected (see Multipart Uploads) |
| `buckets[].bucket` | Bucket name |
| `buckets[].prefixes[].prefix` | Key prefix to poll (may be empty to scan the whole bucket) |
| `buckets[].prefixes[].format` | One of `json_gz`, `jsonl`, `json`, `xml`, `text_gz`, `text`. `xml` gives one JSON row per record element and unwraps a SOAP envelope. A Fault (`soap_fault`), a DOCTYPE, a nest past 64 elements or a file that ends inside an element fails the prefix's tick and the checkpoint stays put |
| `buckets[].prefixes[].source_tag` | Record source tag (`object_store.<source_tag>`). A tag that names a format or repeats is rejected at load |
| `buckets[].prefixes[].topic` | Optional per-prefix topic override |

Prefixes run in tag order, not config order.

### Environment Variables

Top-level source fields follow the
`DFE_FETCHER_SOURCES__OBJECT_STORE__<FIELD>` pattern (double underscores):

```bash
export DFE_FETCHER_SOURCES__OBJECT_STORE__ENABLED="true"
export DFE_FETCHER_SOURCES__OBJECT_STORE__TOPIC="object_store"
```

The `backends` list (with its nested buckets and prefixes) is awkward to
express purely as environment variables. Define backends in the config
file and inject only the credentials via env. The credential fields
accept an `env:` indirection so the secret value itself stays in the
process environment, not in the YAML:

```yaml
backends:
  - provider: s3
    region: "ap-southeast-2"
    access_key_id: "env:AWS_ACCESS_KEY_ID"
    secret_access_key: "env:AWS_SECRET_ACCESS_KEY"
```

```bash
export AWS_ACCESS_KEY_ID="AKIA..."
export AWS_SECRET_ACCESS_KEY="wJalrXUtnFEMI..."
```

### Secrets Manager

Keep static keys out of the config file with `credential_secret`. It
resolves to a JSON object containing both keys and takes precedence over
the inline `access_key_id` / `secret_access_key` fields:

```yaml
sources:
  object_store:
    enabled: true
    topic: "object_store"
    backends:
      - provider: s3
        region: "ap-southeast-2"
        credential_secret: "vault:kv/data/dfe/aws-s3-reader:credentials"
        buckets:
          - bucket: "aws-waf-logs-example"
            prefixes:
              - prefix: "AWSLogs/123456789012/WAFLogs/ap-southeast-2/"
                format: json_gz
                source_tag: "aws_waf"
```

The vault secret should contain JSON:

```json
{
  "access_key_id": "AKIA...",
  "secret_access_key": "wJalrXUtnFEMI..."
}
```

The keys `AccessKeyId` / `SecretAccessKey` (AWS casing) are also accepted.

## Verification

1. Confirm the IAM identity can list and read the prefix directly:

   ```bash
   aws s3api list-objects-v2 --bucket aws-waf-logs-example \
     --prefix AWSLogs/123456789012/vpcflowlogs/ --max-items 1 \
     --query 'Contents[0].Key' --profile dfe-fetcher-s3-reader
   ```

   A key in the answer confirms `s3:ListBucket`. Then download that object
   to confirm `s3:GetObject`:

   ```bash
   aws s3 cp "s3://aws-waf-logs-example/<that-key>" - \
     --profile dfe-fetcher-s3-reader > /dev/null
   ```

2. Start dfe-fetcher with the object_store source enabled and watch the logs. A working prefix logs `unit tick complete` with its `rows`, `filtered`, `oversize`, `refused` and `flushes` counts on every tick. A rejected listing logs `unit tick failed` with the API's text.

   An object key with a `.` or `..` path segment is never read, because its URL is another object's. Each prefix logs the first one. Each key counts in `dfe_fetcher_object_keys_refused_total` at every listing until the checkpoint passes it.

3. The health check is the key pair resolving, with no probe request.

4. Emitted records carry a `_dfe_fetcher_object` envelope with `provider`, `bucket`, `key`, `last_modified`, and `size`, so you can filter and route downstream.

## Cost

The LIST and GET calls may generate usage charges (requests and any
cross-region or egress transfer). A longer fetch interval makes fewer of them.
The producing service's own logging and storage is billed separately.

## References

- S3 object metadata, multipart `Last-Modified` is the initiation time:
  <https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html>
- S3 ListMultipartUploads:
  <https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html>
- S3 lifecycle rule to abort incomplete multipart uploads:
  <https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html>
- S3 read-only IAM policy (two-ARN pattern):
  <https://docs.aws.amazon.com/AmazonS3/latest/userguide/example-bucket-policies.html>
- AWS IAM example - read access to an S3 bucket:
  <https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_examples_s3_rw-bucket.html>
- VPC Flow Logs to S3:
  <https://docs.aws.amazon.com/vpc/latest/userguide/flow-logs-s3.html>
- AWS WAF logging to S3:
  <https://docs.aws.amazon.com/waf/latest/developerguide/logging-s3.html>
