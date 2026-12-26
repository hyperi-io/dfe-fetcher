<!-- Project:   dfe-fetcher                            -->
<!-- File:      docs/reference/db-drivers.md            -->
<!-- Purpose:   Reference for the database engines: driver, licence, image, connection form, authentication, tail key, checkpoint -->
<!-- Language:  Markdown                                 -->
<!--                                                     -->
<!-- License:   BUSL-1.1                                 -->
<!-- Copyright: (c) 2026 HYPERI PTY LIMITED              -->

# Database drivers

Status: stable. What each engine is tested against, and what is not, is under [What is proven where](#what-is-proven-where).

A `sources.db` instance names an engine, and the engine decides what has to
be in the image: `odbc` speaks to any SQL engine through unixODBC and that
engine's ODBC driver, `clickhouse`, `mongodb` and `hana` are pure Rust clients
with nothing to install. The table below is one row per engine: the driver,
its licence, whether the runtime image ships it or the operator adds it in a driver layer,
the connection form, what a tail needs of its key, and what the tail commits.
The grammar every row shares (`stores`, `batch`, `filter`, `accumulate`) is
annotated in `config.example.yaml`. The code is `crates/db/src/`.

## What the image ships

The release binary is built with `db-odbc`, `db-clickhouse`, `db-mongodb` and
`db-hana` (`build.rust.features` in `.hyperi-ci.yaml`), and the runtime image the
deployment contract generates (`Dockerfile`, from `dfe-fetcher
emit-dockerfile`) installs the unixODBC driver manager (`libodbc2`) and the
three open-licence drivers as Debian packages: psqlodbc (`odbc-postgresql`),
MariaDB Connector/ODBC (`odbc-mariadb`) and sqliteodbc (`libsqliteodbc`). Each
registers itself in `/etc/odbcinst.ini` on install, so `odbcinst -q -d` in the
image lists `MariaDB Unicode`, `SQLite`, `SQLite3`, `PostgreSQL ANSI` and
`PostgreSQL Unicode`. `db-clickhouse`, `db-mongodb` and `db-hana` need nothing
from the image.

unixODBC is the one C library the binary links dynamically: odbc-sys has no
load-on-demand mode, so the binary needs `libodbc.so.2` at start, and the
driver manager loads each engine's driver by name from `odbcinst.ini` at
connect time.

The image doesn't ship the Microsoft ODBC Driver 18 for SQL Server, which
comes under a Microsoft EULA, so the operator adds it in a driver layer like
the one below. Until the operator accepts that licence (<https://aka.ms/odbc18eula>) with
`odbc.mssql.accept_eula: true` (env `DFE_FETCHER__ODBC__MSSQL__ACCEPT_EULA=true`),
a `mssql` instance is rejected at load. Microsoft's install steps are at
<https://learn.microsoft.com/en-us/sql/connect/odbc/linux-mac/installing-the-microsoft-odbc-driver-for-sql-server>.

Oracle, Snowflake, Databricks and BigQuery drivers are click-through
downloads the operator installs under their licences, in a driver layer
built FROM our image. The driver's installer registers it in
`odbcinst.ini`, or the layer appends the entry itself:

```dockerfile
FROM ghcr.io/hyperi-io/dfe-fetcher:<version>
USER root
COPY snowflake-odbc.deb /tmp/
RUN apt-get update && apt-get install -y /tmp/snowflake-odbc.deb && rm -rf /var/lib/apt/lists/* /tmp/*.deb
USER 1000
```

## The matrix

The driver each engine runs on, and whether the released image has it:

| Engine | `engine` / `dialect` | Driver | Licence | In the image |
| --- | --- | --- | --- | --- |
| PostgreSQL, and the PostgreSQL wire (Redshift, CockroachDB, Cloud SQL, RDS) | `odbc` / `postgres` | psqlodbc (`odbc-postgresql`, `PostgreSQL Unicode`) | LGPL-2.1 | Shipped |
| MariaDB, MySQL, and their managed forms | `odbc` / `mysql` | MariaDB Connector/ODBC (`odbc-mariadb`, `MariaDB Unicode`). Works against MySQL servers | LGPL-2.1 (MySQL Connector/ODBC is GPL and can't ship) | Shipped |
| ClickHouse, ClickHouse Cloud | `clickhouse` | The official HTTP client crate plus `dfe-clickhouse` (pure Rust) | MIT OR Apache-2.0 (`clickhouse`), Apache-2.0 (`dfe-clickhouse`) | Nothing to install |
| SQL Server, Azure SQL, Synapse | `odbc` / `mssql` | Microsoft ODBC Driver 18 (`msodbcsql18`) from packages.microsoft.com | Microsoft EULA, click-through, redistributable under its terms | Operator driver layer, and rejected at load until `odbc.mssql.accept_eula: true` |
| Oracle, Autonomous, RDS Oracle | `odbc` / `oracle` | Oracle Instant Client ODBC | OTN licence, click-through | Operator driver layer |
| SQLite | `odbc` / `sqlite` | sqliteodbc (`libsqliteodbc`, `SQLite3`) | Permissive (the driver's BSD-style licence) | Shipped |
| Snowflake | `odbc` / `snowflake` | Snowflake ODBC driver | Snowflake client licence, click-through | Operator driver layer |
| Databricks | `odbc` / `databricks` | Simba Spark ODBC (Databricks-distributed) | Proprietary, click-through | Operator driver layer |
| BigQuery | `odbc` / `bigquery` | Simba Google BigQuery ODBC Connector (Google-distributed) | Proprietary, click-through | Operator driver layer |
| Redshift with Amazon's driver | `odbc` / `postgres` | Amazon Redshift ODBC driver, or psqlodbc over the PostgreSQL wire | Apache-2.0 (Amazon's), LGPL-2.1 (psqlodbc) | Operator driver layer (Amazon's), shipped (psqlodbc) |
| MongoDB, Atlas, and the MongoDB wire (DocumentDB, Cosmos DB for MongoDB) | `mongodb` | The official `mongodb` crate and `bson` (pure Rust) | Apache-2.0 (driver), MIT (bson) | Nothing to install |
| SAP HANA, HANA Cloud, HANA Express | `hana` | `hdbconnect_async` (pure Rust, TLS through rustls). SAP's ODBC driver is not used | MIT OR Apache-2.0 | Nothing to install |

DynamoDB, the Cosmos DB SQL API, Elasticsearch and OpenSearch are not `sources.db` engines. Read them with a REST profile under `sources.rest` ([profile-grammar.md](profile-grammar.md)).

### Connecting and tailing

The form each `connection_string` takes, and what a tail resumes on:

| Engine | Connection form | Tail key | Checkpoint |
| --- | --- | --- | --- |
| PostgreSQL, and the PostgreSQL wire (Redshift, CockroachDB, Cloud SQL, RDS) | `Driver={PostgreSQL Unicode};Server=..;Port=..;Database=..;Uid=..;Pwd=..;UseDeclareFetch=1;BoolsAsChar=0` -- `UseDeclareFetch=1` is required or the driver buffers the whole result set. `BoolsAsChar=0` makes booleans JSON booleans | NOT NULL columns of the query's result. A plain name folds to lower case, `"Name"` keeps its case | Key tuple of the last acknowledged row |
| MariaDB, MySQL, and their managed forms | `Driver={MariaDB Unicode};Server=..;Port=..;Database=..;User=..;Password=..;NO_CACHE=1;FORWARDONLY=1` -- both knobs required or the driver buffers the result set | NOT NULL columns. Names keep their case, `` `name` `` delimits | Key tuple of the last acknowledged row |
| ClickHouse, ClickHouse Cloud | `http[s]://user:password@host:8123/database` | NOT NULL columns of the query's result. Their types are read from `DESCRIBE (query)` at the first tail and bound as `{k<i>:Type}` placeholders | Key tuple of the last acknowledged row |
| SQL Server, Azure SQL, Synapse | `Driver={ODBC Driver 18 for SQL Server};Server=host,1433;Database=..;Uid=..;Pwd=..;Encrypt=yes` | NOT NULL columns. Names keep their case, `[name]` delimits | Key tuple of the last acknowledged row |
| Oracle, Autonomous, RDS Oracle | `Driver={Oracle ODBC driver};DBQ=host:1521/service;UID=..;PWD=..` | NOT NULL columns. A plain name folds to UPPER case, `"Name"` keeps its case. 12c Release 1 or later | Key tuple of the last acknowledged row |
| SQLite | `Driver={SQLite3};Database=/path/to/file.db` | NOT NULL columns. Names keep their case | Key tuple of the last acknowledged row |
| Snowflake | `Driver={SnowflakeDSIIDriver};Server=<account>.snowflakecomputing.com;Database=..;Schema=..;Warehouse=..;Uid=..;Pwd=..` | NOT NULL columns. A plain name folds to UPPER case, `"Name"` keeps its case | Key tuple of the last acknowledged row |
| Databricks | `Driver={Simba Spark ODBC Driver};Host=..;Port=443;HTTPPath=..;SSL=1;ThriftTransport=2;AuthMech=3;UID=token;PWD=<token>` | NOT NULL columns. Names keep their case, `` `name` `` delimits | Key tuple of the last acknowledged row |
| BigQuery | `Driver={Simba Google BigQuery ODBC Connector};Catalog=<project>;OAuthMechanism=0;Email=<service account>;KeyFilePath=<key.json>` | NOT NULL columns. Names keep their case, `` `name` `` delimits | Key tuple of the last acknowledged row |
| Redshift with Amazon's driver | As PostgreSQL, with Amazon's driver name when used | As PostgreSQL | Key tuple of the last acknowledged row |
| MongoDB, Atlas, and the MongoDB wire (DocumentDB, Cosmos DB for MongoDB) | `mongodb://user:password@host:27017/?authSource=admin`, or `mongodb+srv://...` for Atlas | Change stream (the default): none, the server orders events, but the deployment must be a replica set. Keyset: `_id` | Change stream: the resume token of the last acknowledged event. Keyset: the `_id` of the last acknowledged document |
| SAP HANA, HANA Cloud, HANA Express | `hdbsqls://user:password@host:443?use_mozillas_root_certificates` for HANA Cloud, `hdbsql://user:password@host:39017` plain. Percent-encode `@ : / ? # %` in the user name and password | `NOT NULL` columns of the query's result, and a nullable one is rejected at the first tail. `SYS.AUDIT_LOG` has no `NOT NULL` column and no unique id, so `config.example.yaml` coalesces its keys and ends them in a hash. A plain name folds to UPPER case, `"Name"` keeps its case | Key tuple of the last acknowledged row |

The driver name in a connection string is whatever `odbcinst -q -d` lists on
the host. The names above are the packages' defaults.

## Authentication

`connection_string` is ONE string, resolved once when the store first
connects. So an auth form fails here unless the whole credential fits in that
string, or in files inside the container. A form that needs a
short-lived token minted per connection doesn't work, because nothing
re-resolves the string between connects. Those are listed as unsupported below
rather than left to fail at connect time.

Two limits apply to every row. The string is a credential spec, so it may be
`vault:`, `bao:`, `openbao:`, `env:` or `file:` and the plaintext never sits in
config. An `aws:` prefix needs a secrets feature the fetcher doesn't build and
is rejected at load naming the prefix rather than reaching the driver as literal
text. And a
credential the driver reads from disk (a key file, a wallet, a certificate) has
to be mounted into the image. The spec mechanism doesn't fetch it.

### PostgreSQL

- In the connection string: User and password (`Uid`, `Pwd`). TLS client certificate through psqlodbc's `pqopt`, which forwards libpq's `sslmode`, `sslcert`, `sslkey`, `sslrootcert`
- Needs a file mounted: The certificate, key and root CA
- Not possible here: Kerberos and GSSAPI: libpq has `krbsrvname`, `gssencmode` and `gsslib`, but psqlodbc documents no keyword for them and demonstrates `pqopt` with the TLS set alone, so treat it as undocumented rather than available. Azure Database for PostgreSQL Entra auth -- see below

### MariaDB, MySQL

- In the connection string: User and password. TLS client certificate (`SSLCERT`, `SSLKEY`, `SSLCA`, `SSLVERIFY=1`). Absolute paths are required
- Needs a file mounted: The certificate, key and CA

### ClickHouse

- In the connection string: User and password in the URL (`http[s]://user:password@host/db`)
- Needs a file mounted: A private CA, and the client certificate and key of mutual TLS, named in the store's [`tls` section](configuration.md#clickhouse-store-tls)

### SQL Server, Azure SQL, Synapse

- In the connection string: User and password. Entra service principal (`Authentication=ActiveDirectoryServicePrincipal`, client id in `UID`, secret in `PWD`). Managed identity (`Authentication=ActiveDirectoryMsi`, with `UID` for a user-assigned identity). Kerberos (`Trusted_Connection=yes`)
- Needs a file mounted: Nothing for the Entra forms. Kerberos needs an external ticket cache the driver doesn't create
- Not possible here: An Entra ACCESS TOKEN. Microsoft documents no DSN or connection-string keyword for it: it is set through a connection attribute, and its buffer must outlive the connection handle, so a config-driven caller can't supply it. Client certificates are documented for loopback connections alone, on SQL Server on Linux, not as a general login

### Oracle

- In the connection string: User and password. Nothing else: the ODBC keyword set has no auth parameter beyond these
- Needs a file mounted: Wallet and TCPS, and Kerberos, are Oracle Net configuration in `tnsnames.ora` and `sqlnet.ora` found through `TNS_ADMIN`, so the credential is entirely out of band and the string has none of it

### Snowflake

- In the connection string: User and password. Key-pair JWT (`AUTHENTICATOR=SNOWFLAKE_JWT` with `PRIV_KEY_FILE`, plus `PRIV_KEY_FILE_PWD` for an encrypted key) -- the driver signs the assertion itself. OAuth client credentials (`AUTHENTICATOR=oauth_client_credentials` with `OAUTH_CLIENT_ID`, `OAUTH_CLIENT_SECRET`, `OAUTH_TOKEN_REQUEST_URL`) -- the driver performs the exchange. Workload identity (`AUTHENTICATOR=workload_identity` with `WORKLOAD_IDENTITY_PROVIDER`), which needs no key file at all. A programmatic access token, which the driver's parameter list takes as `AUTHENTICATOR=programmatic_access_token` with `token` but the feature's guide describes putting it in the password
- Needs a file mounted: The private key for the key-pair form
- Not possible here: An OAuth token minted elsewhere (`AUTHENTICATOR=oauth` with `token`) -- that is a caller-supplied token, not a static credential

### Databricks

- In the connection string: A personal access token (`AuthMech=3`, `UID=token`, the token in `PWD`). OAuth machine-to-machine (`AuthMech=11`, `Auth_Flow=1`, with `Auth_Client_ID`, `Auth_Client_Secret` and `Auth_Scope=all-apis`), where the driver performs the exchange
- Not possible here: Token pass-through (`Auth_Flow=0` with `Auth_AccessToken`), where the caller supplies an OAuth token

### BigQuery

- In the connection string: A service-account key (`OAuthMechanism=0` with `Email` and `KeyFilePath`, or `KeyFile` for the key inline). Application Default Credentials (`OAuthMechanism=3`), which falls back to the metadata server's default service account and so needs no key at all. Workload identity federation (`OAuthMechanism=4`). Service-account impersonation (`SAI_Email`, `SAI_Lifetime`, `SAI_Scopes`)
- Needs a file mounted: The key file, unless `KeyFile` has it inline or `OAuthMechanism=3` is used

### Redshift

- In the connection string: IAM with explicit keys (`IAM=1` with `AccessKeyID`, `SecretAccessKey`, optional `SessionToken`), a shared profile (`Profile`), or the instance role (`InstanceProfile=1`). The driver calls STS and requests cluster credentials itself
- Needs a file mounted: `Profile` reads a shared credentials file
- Not possible here: The IdP token plugin, which Amazon states the calling application must generate

### SQLite

- In the connection string: Nothing: the file is the database and the driver takes no credential
- Needs a file mounted: The database file itself

### SAP HANA

- In the connection string: User and password in the URL, authenticated with SCRAM-SHA-256 or SCRAM-PBKDF2-SHA256, the two methods the driver has (its `authentication` module holds those two). TLS is `hdbsqls://` with one trust option: `use_mozillas_root_certificates` (HANA Cloud), `tls_certificate_dir=<dir>` or `tls_certificate_env=<variable>`
- Needs a file mounted: The CA certificates for the two private-authority forms
- Not possible here: SAML, JWT, X.509 client certificates and Kerberos: the driver has no method for them

### MongoDB

- In the connection string: SCRAM (`authMechanism=SCRAM-SHA-256` or `SCRAM-SHA-1`, with `authSource`), which is the on-prem form and the one this engine is for. Workload identity (`authMechanism=MONGODB-OIDC` with `authMechanismProperties=ENVIRONMENT:k8s`, `azure` or `gcp`, the latter two with `TOKEN_RESOURCE`), where the driver mints the token from that environment itself
- Needs a file mounted: The projected service-account token for the `k8s` form, which Kubernetes mounts itself
- Not possible here: `MONGODB-AWS` and `GSSAPI`: driver build features this binary doesn't enable, the first because it links the AWS SDK's credential stack. `MONGODB-OIDC` with no `ENVIRONMENT`, which needs a token callback the driver expects the application to supply. Each is rejected naming the reason: at load for a literal connection string, at connect for a `vault:` or other spec. `MONGODB-X509` is set through the URI and needs no auth feature, but the driver's documentation demonstrates X.509 through a programmatic credential and no other way, so it is unproven here rather than supported

### Forms that need a token minted per connection

These are unsupported, and the reason is the same in each case: the
credential is a token valid for minutes to an hour, and `connection_string`
resolves once. Supporting them means re-resolving the string per connect.

- **Azure Database for PostgreSQL** with Entra. The user name is the Entra
  principal and the PASSWORD is an access token, obtained out of band and valid
  for a matter of minutes.
- **Google Cloud SQL** with IAM database authentication. The password is a login
  token valid for about an hour. Google's guidance is that long-lived or
  pooled processes use a connector rather than a pasted token, and the token can
  exceed a client's password field.
- **Caller-supplied OAuth tokens** on Snowflake, Databricks and Redshift, listed
  per engine above. The driver accepts a token but will not obtain one, so
  something outside the fetcher has to mint and rotate it.

Everything else in the matrix either fits in the string or sits in a file, which
is why the supported set is wider than user and password and still a
static configuration.

## Dialect notes

The keyset SQL a tail runs is built per dialect in `crates/db/src/keyset.rs`,
and the unit tests there pin each of these:

- The predicate. Engines with row-value comparison take `(a, b) > (?, ?)`.
  SQL Server and Oracle do not, and take the expanded
  `a > ? OR (a = ? AND b > ?)` with the leading values bound once per
  disjunct. HANA takes the expanded form as well, because ordered comparison of
  row values is not in the SAP reference pages we read. Values are always bound as parameters (ODBC `?`, ClickHouse
  `{k<i>:Type}`), never written into the SQL text.
- The cap. `LIMIT n` everywhere except SQL Server, where
  `OFFSET 0 ROWS FETCH NEXT n ROWS ONLY` is a sub-clause of `ORDER BY` (so
  the no-key form is `TOP (n)`), and Oracle's `FETCH FIRST n ROWS ONLY`,
  which needs 12c Release 1 or later.
- The alias. The operator's query becomes a derived table,
  `(query) AS dfe_tail`. Oracle rejects `AS` before a table alias (ORA-00933)
  and gets `(query) dfe_tail`.
- Delimiting. A key that is not a plain identifier (a space, a dash, a dot)
  is delimited in the dialect's form: `[name]` on SQL Server, `` `name` `` on
  MariaDB, MySQL, ClickHouse, BigQuery and Databricks, `"name"` elsewhere. A
  key the operator delimited is written as given, and its bare name
  is what the row JSON is read under.
- Case. A plain (undelimited) key is written as given and the engine folds
  it: PostgreSQL to lower case, Oracle and Snowflake to upper, the rest keep
  it. The row JSON has the column under the folded name, which is where
  the tail reads its checkpoint value. Write a case-sensitive column
  delimited.
- HANA timestamps. A `TIMESTAMP`, `SECONDDATE`, `DATE` or `TIME` lands as ISO text
  with no zone (`2026-11-20T01:02:03.1234567`), because HANA stores none. The
  checkpoint binds it back as `CAST(? AS TIMESTAMP)` with a space for the `T`.
- HANA keys and large objects. The key columns' types come from the query's own result metadata, and each
  bound value is parsed by the prepared statement's parameter descriptor,
  because the driver rejects an `INT` parameter given a `BIGINT`. `DECIMAL`
  lands as a number when 15 digits hold it exactly and as text otherwise, so a
  `DECIMAL` key beyond that is better written as an integer or a string in the
  query. An NCLOB, CLOB or BLOB is read in full and held to `batch.max_text_bytes`
  or `batch.max_binary_bytes`.
- HANA round trips. The driver fetches by rows. The first round trip
  fetches one row. Each later one is sized from the width of the recent rows to
  about `batch.max_bytes`, capped at `batch.max_rows` and at twice the round
  trip before. A second cap holds whatever the rows look like: `batch.max_bytes`
  over the widest row the declared column types allow, with a string held to
  `batch.max_text_bytes` and a binary to `batch.max_binary_bytes`. A table with a
  wide declared column therefore fetches few rows a round trip. The rows of a
  round trip sit outside the memory lease.
- Timestamps. Every other engine reports timestamps as RFC 3339 UTC (the session
  is pinned to UTC on PostgreSQL and MariaDB) and the checkpoint binds that
  text back. ClickHouse's parameter parser takes the ISO form without the
  `Z`, so the store binds a `DateTime` key without it under
  `session_timezone=UTC`, whatever zone the column renders in.

## What the tail commits

A tail row has its key as a mark. The driver folds the marks of a flush
and commits the last one once the transport has acknowledged the
batch, under the cursor key `{instance}.{connection}.{unit}` in the cursor
store. The next tick binds the committed values back: as the keyset
predicate's parameters on a SQL engine, as `start_after` on a MongoDB change
stream, as `_id > value` on a MongoDB keyset. A tick that fails commits
nothing and re-fetches from the previous checkpoint, so a row is never lost
and may be seen twice after an aborted tick.

A change stream sees every
insert, update, replace and delete as an event with the current document. A
keyset tail, on any engine, sees rows with a key that sorts after the checkpoint,
which is inserts and nothing else unless the key is a change timestamp.

One tick reads pages of `limit` rows, each resuming past the last row of the
page before, and ends on the first short page or at `max_pages_per_tick`: a
store that is behind catches up over several ticks instead of holding one
open, and `dfe_fetcher_tail_pages_full_total` counts the pages that came back full.

A change stream that saw no event still commits. The tick ends with the
stream's post-batch resume token, so an idle collection doesn't leave the
committed token trailing the oplog's window. Once the oplog no longer reaches
that token the server answers code 286, which the tail reports naming the
unit, and its checkpoint has to be cleared to restart from the present. The stream binds
its token with `start_after` rather than `resume_after`, which is what lets it
resume past the `invalidate` a dropped collection ends a stream with.

## What is proven where

The integration tests under `crates/fetcher/tests/integration/` run the dump and the tail through the driver: PostgreSQL and MariaDB through their ODBC drivers, ClickHouse over HTTP, MongoDB as a standalone server for the dump and the keyset tail and as a one-member replica set for the change stream. The ODBC suites start their database container per test, and the ClickHouse and MongoDB suites share the run's one server, each test on a table or dedicated database ([../testing.md](../testing.md)). Each tail proof inserts rows, ticks, stops, ticks again on a fresh driver over the same cursor store, and checks that every row landed once in key order and that the checkpoint after the first tick was the last acknowledged row's.

SQL Server and Oracle have the same proof, gated on their operator-supplied driver being registered with the host's driver manager: absent the driver the test skips saying so, in CI as well, because the driver is a click-through licence no shared runner has. The dialect each needs is pinned by unit test regardless. CI and the release gate run the PostgreSQL and MariaDB ODBC proofs, where a missing driver fails the test instead of skipping it.

SAP HANA runs by hand, as the module comment of `crates/fetcher/tests/e2e/hana.rs` sets out. Seven tests ran against SAP HANA Cloud over TLS with a password login: a probe and a rejected wrong password, a tail resumed past rows that tie on the first key, a LOB over its batch cap, a nullable key rejected and a coalesced one accepted, wide rows under a small byte budget, narrow rows followed by wide ones, and `SYS.AUDIT_LOG` paged one row at a time on a hashed key.

A HANA Express container over plain `hdbsql://` ran earlier forms of the first four, before the nullable-key test and the hashed audit key existed. The Cloud audit log held one row when they ran, so the multi-row resume is proven on the test table and the audit view proves the query and its keys. Neither CI nor the release gate runs them. The tail statement, the type mapping and the URL decoding are unit tests.
