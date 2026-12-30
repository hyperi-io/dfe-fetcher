# dfe-fetcher documentation

How dfe-fetcher is built, and how to set up each cloud source it pulls from.

- [dfe-fetcher architecture](architecture.md)
- [Cloud and SaaS Setup Guides](cloud-setup/README.md)
- [Source framework](internals.md) -- the readers, the tick and cursors
- [Emitter](delivery.md) -- the send path, dead letters, delivery guarantees and the fields every record carries
- [Signed files](signed-files.md) -- records from a remote site that arrive as files
- [Extractors](extractors.md) -- the container and Vector extractors, and when to use each over a profile
- [Reference](reference/README.md)
- [Testing](testing.md) -- test levels and the shared test services
- [Performance counts](performance.md) -- the instruction-count bench and its workloads
- [config-schema.yaml](config-schema.yaml) -- the configuration as a JSON Schema (YAML)
- [config-schema.json](config-schema.json) -- the configuration as a JSON Schema (JSON)
- [capability-catalog.yaml](capability-catalog.yaml) -- what the app can do, as a catalogue (YAML)
- [capability-catalog.json](capability-catalog.json) -- what the app can do, as a catalogue (JSON)
