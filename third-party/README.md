# Third-party code copied into this repository

Each directory below is a copy of an upstream crate, kept under its own licence
(the `LICENSE` file in each directory is the upstream text, verbatim) and built
as a path-only, `publish = false` workspace member. The local edits detach the
crate from its upstream workspace, plus two behaviour changes. A file
truncated in place under the same device and inode (copytruncate), or found
shorter than its checkpoint at start, is read again from its first byte
(`vector-file-source/src/file_watcher/mod.rs` and the `file_server.rs` read
loop that calls it). A path that is not UTF-8 is read under its lossy name
instead of panicking (`file_server.rs` and `paths_provider.rs`). Each edit is
marked in place with a `dfe-fetcher:` comment. Re-sync by diffing against the
recorded commit.

| directory | upstream | path | commit | licence |
|---|---|---|---|---|
| `vector-file-source/` | <https://github.com/vectordotdev/vector> | `lib/file-source` | `0141894cb40218aff7fcb308dd32847dd875bf74` | MIT |
| `vector-file-source-common/` | <https://github.com/vectordotdev/vector> | `lib/file-source-common` | `0141894cb40218aff7fcb308dd32847dd875bf74` | MIT |
