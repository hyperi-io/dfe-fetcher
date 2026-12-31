# Signed files from a remote site

A dfe-receiver at a remote site can write its records to numbered, signed files. A copy job or a data diode carries them, and `signed_files` reads them here. [configuration.md](reference/configuration.md#signed-files) lists every key.

```yaml
signed_files:
  enabled: true
  path: /srv/incoming               # where the copies land
  state_path: /var/lib/dfe-fetcher/signed-files
  sites:
    north-1:
      public_keys_file: /etc/dfe-sites/north-1.pub
      writes:
        - { org: acme, sources: [web, dns] }
dlq:
  enabled: true                     # required while signed_files is on
  file:
    durable: true
    path: /var/lib/dfe-fetcher/dlq
kafka:
  brokers: ["kafka:9092"]
```

Keep `state_path` and `dlq.file.path` on volumes that outlive the pod.

- Every record is delivered at least once. A restart can bring a whole file again.
- A record outside its site's `writes`, or one no output can take, is dead-lettered whole. The entry's `reason` names the site and why. For a record the site dead-lettered itself, which carries `_dead_letter`, the reason is that text.
- A record the site rules refuse has its `_org_id` renamed to `_org_id_original`. One over 900 KiB, or with two `_org_id` keys, is kept in an array instead.
- An outbound `drop` filter of your own drops the records it matches. `transport_filtered_total` counts them, and they count as delivered too.
- A site whose output is down waits, with its files on disk. The other sites go on.
- A site whose state can't be opened is logged with the reason and tried again, at most a minute apart. The other sites go on, and the pod stays ready.
- A site whose folder or state volume fails later shows as `degraded` under `signed_files:<site>` at `/health/detailed` on the ingest port. With `ingest` off, look in the log for `A component's health changed`, which names the component and its state. The pod stays ready while `health.report_only` has `transport:signed-files`, its default.
- The state volume needs room for a copy of each file being read, `max_open_files` for each site.
- The fetcher never deletes from `path`, and nothing it reports says which files are finished. Don't delete files there, or let the copy job mirror deletions into it. Size the volume to keep every file the sites send.

## Replace a site's key

Each site has keys of its own. Add the new public key to the site's file or to `public_keys`, and reload. Then change the key at the site. Take the old one out once its last files are read.

## When files are missing

Files are numbered, so one that never came shows. When `signed_files_missing` rises, the log names the generation, the count and the first run of missing numbers. The rest are the numbers that lack a `.ndjson.zst` or a `.manifest` in `path`.

Copy them again from the site's `outbox/`. The site keeps a file there for its `keep_hours`, 72 by default, or less once the outbox passes its `max_kept_bytes`.

If the site no longer has a file, close the gap with the reason:

```yaml
      closed_gaps:
        - { generation: 0198c0de-0000-7000-8000-00000000000a, first: 41, last: 43, why: "the site lost its disk" }
```

## When a site starts again

A site rebuilt with an empty queue counts from 1 under a new generation. Its records are delivered at once, and the log says once that the generation isn't accepted. If you rebuilt it, set `accept_generation` to that generation. If you didn't, somebody else may hold the site's key.

## What to watch

| Metric | Watch for |
|---|---|
| `signed_files_site_quiet{site}` | 1: no signed list from the site for `quiet_ms` |
| `signed_files_missing{site}` | Over 0: files to copy again |
| `signed_files_conflicts_total{site}` | Any rise: a number used twice, from an old copy of the site's queue or a second sender with its key |
| `signed_files_rejected_total{reason}` | A steady rise: damaged or unreadable files |
| `dfe_fetcher_signed_files_records_dead_lettered_total{site,reason}` | Any rise. `not_allowed` is a pair not in `writes` |
| `dfe_fetcher_signed_files_last_finished_timestamp_seconds{site}` | A time that stops moving while files arrive |
| `dfe_fetcher_signed_files_held{site}` | 1: a dead letter has no place in the queue, so its file waits. The log line has the reason and the numbers of the files not finished |
