<p align="center">
  <img src="https://raw.githubusercontent.com/Eng-Abdelrahman-Mostafa/laravel-rust-tenants/main/assets/logo.png" alt="laravel-rust-tenants logo" width="200">
</p>

# laravel-rust-tenants

[![crates.io](https://img.shields.io/crates/v/laravel-rust-tenants.svg)](https://crates.io/crates/laravel-rust-tenants)
[![docs.rs](https://img.shields.io/docsrs/laravel-rust-tenants)](https://docs.rs/laravel-rust-tenants)
[![CI](https://github.com/Eng-Abdelrahman-Mostafa/laravel-rust-tenants/actions/workflows/ci.yml/badge.svg)](https://github.com/Eng-Abdelrahman-Mostafa/laravel-rust-tenants/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

## Support

laravel-rust-tenants is free and MIT-licensed. If it saves you time, you can support its development:

<p>
  <a href="https://mostafawave675.gumroad.com/l/qamoga"><img alt="One-time support on Gumroad" src="https://img.shields.io/badge/One--time_support-Pay_what_you_want-ff90e8?style=for-the-badge&logo=gumroad&logoColor=black"></a>
  <a href="https://mostafawave675.gumroad.com/l/orjwl"><img alt="Monthly sponsorship on Gumroad" src="https://img.shields.io/badge/Monthly_sponsor-From_%245%2Fmonth-ff90e8?style=for-the-badge&logo=gumroad&logoColor=black"></a>
</p>

- [One-time contribution](https://mostafawave675.gumroad.com/l/qamoga): pay what you want.
- [Monthly sponsorship](https://mostafawave675.gumroad.com/l/orjwl): Supporter $5, Backer $15 or Sponsor $50 a month.

## Overview

Multi-tenancy for [Laravel Rust](https://github.com/laravel/rust-framework) applications: one codebase,
many tenants, each with its own database (or schema, or row-level-security slice), cache namespace,
files, configuration and log context.

```rust
use tenancy::{TenancyServiceProvider, middleware::InitializeTenancy};

Application::configure()
    .with_providers(|providers| {
        providers.add(TenancyServiceProvider::new().bootstrappers(|builder| {
            builder.default_bootstrappers().tenant_migrations(tenant_migrations())
        }));
    })
    .with_routing(|routing, _| {
        routing.web(|route| {
            route.middleware(InitializeTenancy::new()).group(|route| {
                route.get("/notes", notes::index); // runs against the tenant's database
            });
        });
    })
    .run()
```

The package is named `laravel-rust-tenants`. Its library is named `tenancy`, so you write
`use tenancy::...`. The names `laravel-tenancy` and `laravel-rust-tenancy` were already taken on
crates.io.

## Contents

- [Features](#features)
- [Installation](#installation)
- [Setup](#setup)
- [Configuration reference](#configuration-reference)
- [The tenant context](#the-tenant-context)
- [Isolation modes and bootstrappers](#isolation-modes-and-bootstrappers)
- [Read replicas](#read-replicas)
- [Primary failover](#primary-failover)
- [Retrying interrupted work](#retrying-interrupted-work)
- [Metrics](#metrics)
- [Database hosts: tenancy-agent](#database-hosts-tenancy-agent)
- [Identifying tenants](#identifying-tenants)
- [Middleware](#middleware)
- [Tenants, domains and data](#tenants-domains-and-data)
- [Events](#events)
- [Provisioning](#provisioning)
- [Purging](#purging)
- [Backup and restore](#backup-and-restore)
- [Usage and quotas](#usage-and-quotas)
- [Console commands](#console-commands)
- [Scheduling](#scheduling)
- [Queued jobs](#queued-jobs)
- [Cache](#cache)
- [Files](#files)
- [Broadcasting and rate limits](#broadcasting-and-rate-limits)
- [Impersonation](#impersonation)
- [Syncing resources](#syncing-resources)
- [Testing](#testing)
- [Differences from stancl/tenancy](#differences-from-stancltenancy)
- [Framework limitations](#framework-limitations)

## Features

| Area | What you get | Tested for real against |
| --- | --- | --- |
| Models | `Tenant` (bigint, string or UUID id, a type, custom columns, a JSON `data` column with an atomic merge API) and `Domain` (several per tenant, typed: frontend, backend, admin, custom). The central migrations ship with the crate. | Bigint, string and UUID ids, and custom columns, provisioned and reloaded on PostgreSQL, MySQL and SQLite |
| Context | A task-local current tenant. `run` and `central` are re-entrant and restore the outer context when they return, error, panic or are cancelled. A tenant becomes current only after every bootstrapper succeeds, and the finished bootstrappers are rolled back when a later one fails. | Nesting and restore on PostgreSQL, MySQL and SQLite; errors, panics and cancellation in-process |
| Isolation | Database per tenant (LRU pool registry with a cap), schema per tenant (`search_path`), PostgreSQL row-level security (`set_config` per session or per transaction, plus a policy generator), or hybrid (each tenant shared or dedicated, with promotion from one to the other). | Database per tenant: PostgreSQL, MySQL, SQLite. Schema, RLS and hybrid: PostgreSQL (they are PostgreSQL-only), as a non-superuser role. Hybrid covers mixed placements, migrate, promote with a failure half-way and a resume, and purges in both placements |
| Read replicas | Per-tenant or default replicas for every isolation mode, health checks with replication lag (PostgreSQL) and hysteresis, failover to the primary, a new pool per healthy set (in-flight queries finish on the old one), sticky reads, health shared and checks coordinated through Redis (or any shared central cache store), `tenants:replicas`. Admin paths always use the primary. | A real PostgreSQL primary and streaming replica (`pg_basebackup`): replica killed, restarted and rejoining after the rise count, replay paused past the lag limit, per-tenant overrides and URL entries; shared health between two monitors through Redis |
| Primary failover | PostgreSQL (asking for it on MySQL or SQLite stops the app at boot). Finds the primary among the configured servers and sends writes there (tenant pools, provisioning, migrations, the central connection); optionally promotes the most up-to-date replica when the primary dies, refuses while a replica still streams from it (a partition) or would lose more than a set amount of WAL, promotes once across processes, re-points the other replicas, fences the old primary, rejoins it (`pg_rewind`, or a fresh copy) and switches back without losing writes. `tenants:cluster`, `tenants:cluster:switchover`, `tenants:cluster:rejoin`. Optional synchronous replication managed for zero loss, requests held through a failover, a host agent that rejoins and restarts servers by itself, and `tenants:cluster:setup` for the server settings and a least-privilege role. | A real primary and two streaming replicas: an outside promotion followed, a partition that must not promote, the primary killed and one replica promoted by two monitors through Redis, the other replica following it, the old primary fenced, rewound by its host agent, cloned and switched back to; a request held through the failover; synchronous commits switched on and off with the replica, and settled on a promoted replica; the setup command and its role; a stopped replica restarted by the standalone agent binary |
| Retry | `Tenancy::run_with_retry` runs work again in a new tenant scope after a failover, telling errors that left nothing behind from a connection lost mid-work (maybe at `COMMIT`). | Writes while the primary is down, retried onto the promoted replica; the primary killed between a write and its `COMMIT` |
| Metrics | `Tenancy::metrics()` and a Prometheus endpoint: pools, replica health and lag, each server's role, timeline and WAL position, and the failovers this process ran. | The endpoint over HTTP; roles, primary and counters through a real promotion |
| Bootstrappers | Database, schema, RLS, config overrides, log context and storage, or your own with the `Bootstrapper` trait. They bootstrap in order and revert in reverse. | Database per tenant on PostgreSQL, MySQL and SQLite. Config overrides in-process and on a PostgreSQL queue worker. Storage on local disk and S3 (PostgreSQL). The log context set and restored (PostgreSQL) |
| Resolvers | Domain, subdomain, path, header (`X-Tenant-Id`), query, signed OAuth `state`, lookup table (webhooks), chains, and a cache with invalidation. | Every resolver over real HTTP (PostgreSQL): domain, subdomain, path, header, query, signed state (and a tampered one), lookup and chains. Caching: unit tests |
| Middleware | `InitializeTenancy` (JSON 404 by default, maintenance on every tenant route, universal routes), `PreventAccessFromCentralDomains`, `CentralOnly`. | Real Axum requests for central, tenant and unknown hosts (PostgreSQL) |
| Events | `TenantCreating/Created/Updated/Deleting/Deleted`, `DomainCreated/Updated/Deleted`, `TenancyInitialized/Bootstrapped/Ended`, `TenantProvisioned/ProvisioningFailed`; failover: `PrimaryPromoted`, `PrimarySwitchedOver`, `ServerFenced`, `PrimaryChanged`, `ReplicaHealthChanged`. A `TenantCreating` listener can veto. | Lifecycle events fire once, in order, and a veto leaves nothing behind (PostgreSQL); failover events through a real promotion, fence and switchover |
| Provisioning | One pipeline (row → database/schema → migrate → seed → hooks) with compensation in reverse on failure. `CREATE DATABASE` runs outside any transaction. A queued `ProvisionTenant` job runs it asynchronously. | Pipeline and compensation on PostgreSQL, MySQL and SQLite. The queued `ProvisionTenant` job on PostgreSQL |
| Purge | A preview, a typed confirmation, guards against shared buckets, and an ordered, idempotent teardown. | PostgreSQL, MySQL, SQLite; S3 purge against MinIO |
| Backup and restore | One tenant to a dump plus a manifest (`pg_dump`, `mysqldump`, SQLite `VACUUM INTO`); restore refuses live data unless told to replace it, and never drops the tenant's data before the backup has loaded. Passwords and TLS settings reach the tools without the command line. | Database per tenant on PostgreSQL, MySQL and SQLite; schema per tenant; a dedicated hybrid tenant through forced row security; a corrupt backup that must leave the tenant as it was |
| Usage and quotas | A tenant's database or schema size and its files, against a quota kept in its data; `tenants:usage --fail-over-quota` for a scheduled check. | PostgreSQL, MySQL, SQLite; schemas; local files |
| CLI | `tenants:list`, `tenants:migrate`, `tenants:rollback`, `tenants:seed`, `tenants:run`, `tenants:maintenance`, `tenants:purge`, `tenants:backup`, `tenants:restore`, `tenants:usage`. They share selection flags, isolate failures, run with bounded concurrency, print a summary and exit non-zero when any tenant fails. | Every command on PostgreSQL, MySQL and SQLite; `tenants:run` as real child processes (PostgreSQL) |
| Scheduling | Per-tenant scheduled commands with a type filter, the tenant's own timezone and per-tenant overlap locks. | `schedule:run`, `--tenant-time` with an injected clock and `--without-overlapping` across real processes (PostgreSQL, database cache) |
| Queue | `InTenant` job middleware restores the tenant (its database, cache, files and config) on the worker. Also tenant-scoped unique and overlap keys. | A real `queue:work` process: database driver on PostgreSQL, and Redis |
| Cache | A `tenant` store namespaced per tenant with versioned flushes (never a global flush), plus an explicit central store. | Isolation, flushes and locks on the memory store; cross-process locks on the database store |
| Files | A per-tenant local root, or a prefix in a shared S3 bucket, or the tenant's own bucket. Fails closed outside a tenant. | Local disk; S3 against MinIO |
| Broadcasting | Channel names namespaced by tenant, and fail-closed ownership checks for channel authorization. | Real `/broadcasting/auth` requests with a signing (Reverb) connection |
| Impersonation | Hashed one-time tokens bound to one tenant, plus helpers that save and restore the session state. | Tokens: PostgreSQL, MySQL, SQLite. Session state over HTTP: PostgreSQL |
| Sync | Copies rows between central and tenant tables, with upserts on a shared key. | PostgreSQL, MySQL, SQLite |
| Testing | Per-run database names, a central-only fresh migrate, cleanup of leftovers by exact pattern, and `with_test_tenant`. | Names, `fresh_central` and `cleanup_leftovers` on PostgreSQL, MySQL and SQLite. `with_test_tenant` on PostgreSQL |

"Tested for real" means an integration test drives it against that backend or service. See
[Running the tests](#running-the-tests).

### Cargo features

| Feature | Default | Enables |
| --- | --- | --- |
| `postgres` | yes | PostgreSQL. Required for schema-per-tenant and row-level security. |
| `mysql` | no | MySQL and MariaDB (database per tenant). Integration-tested against MySQL. |
| `sqlite` | no | SQLite (a file per tenant). Integration-tested with file databases. |
| `redis` | no | The framework's Redis cache, queue and session drivers. |
| `s3` | no | S3 disks for tenant files. |

## Installation

```sh
cargo add laravel-rust-tenants
```

or, in `Cargo.toml`, with the features you need:

```toml
[dependencies]
laravel-rust-tenants = { version = "0.5", features = ["postgres"] }
```

The crate needs `laravel-rust` 0.4 and Rust 1.99 or later. Applications on `laravel-rust` 0.3 use
`laravel-rust-tenants` 0.4.

## Setup

1. **Register the provider.** It registers the `Tenancy` service, the central migrations, the
   `tenant` cache driver and the `tenants:*` commands.

   ```rust
   providers.add(TenancyServiceProvider::new().bootstrappers(|builder| {
       builder
           .default_bootstrappers()               // isolation from TENANCY_ISOLATION, + config overrides + log context
           .bootstrapper(tenancy::storage::Storage) // per-tenant files (optional)
           .tenant_migrations(tenant_migrations())  // laravel::db::migrations!(fn tenant_migrations = "database/tenant")
           .seeder("demo", || Box::pin(async { Ok(()) }))
   }));
   ```

2. **Set the central domains**, the hosts that serve your central application:

   ```ini
   TENANCY_CENTRAL_DOMAINS=example.com,admin.example.com
   ```

3. **Migrate the central database** with `laravel migrate`. This creates `tenants`, `domains`,
   `tenant_lookups` and `tenant_impersonation_tokens`.

4. **Create a tenant:**

   ```rust
   let tenant = Provisioner::new(tenancy.clone())
       .provision_with_domains(Tenant::new(0).with("name", "Acme"), vec![("acme.example.com".into(), DomainKind::Frontend, true)])
       .await?;
   ```

5. **Put tenant routes behind `InitializeTenancy`** and central routes behind `CentralOnly`.

A complete runnable application lives in [`examples/minimal`](examples/minimal/main.rs).

## Configuration reference

`TenancyServiceProvider` reads `TenancyConfig::from_env` unless your application already put a
`TenancyConfig` in the config. Either way, every field can be changed in a `with_config` callback.

| Variable | Field | Default | Meaning |
| --- | --- | --- | --- |
| `TENANCY_ID_KIND` | `id_kind` | `bigint` | `bigint`, `string` or `uuid`. |
| `TENANCY_CENTRAL_DOMAINS` | `central_domains` | none | A comma-separated list of hosts that are never tenants. |
| `TENANCY_CENTRAL_CONNECTION` | `central_connection` | the app's default | The connection that holds the tenant tables. |
| `TENANCY_CUSTOM_COLUMNS` | `custom_columns` | none | Real columns on `tenants` that `Tenant::column` / `set_column` read and write. |
| `TENANCY_ISOLATION` | `database.isolation` | `database` | `database`, `schema`, `rls`, `hybrid` or `none`. Any other value means `database`. |
| `TENANCY_HYBRID_DEFAULT` | `database.default_placement` | `shared` | Under `hybrid`, where a tenant with no `data.tenancy_placement` lives: `shared` or `dedicated`. |
| `TENANCY_TEMPLATE_CONNECTION` | `database.template_connection` | the central connection | The connection whose settings tenant connections copy. |
| `TENANCY_DB_PREFIX` / `TENANCY_DB_SUFFIX` | `database.database_prefix` / `_suffix` | `tenant_` / none | Tenant database names. Purge refuses when both are empty. |
| `TENANCY_SCHEMA_PREFIX` | `database.schema_prefix` | `tenant_` | Tenant schema names. |
| `TENANCY_MAX_OPEN_POOLS` | `database.max_open_pools` | `50` | The cap on open tenant pools. Idle pools are evicted in LRU order. |
| `TENANCY_TENANT_POOL_SIZE` | `database.tenant_pool_size` | `5` | Connections per tenant pool. |
| — | `database.on_registry_full` | `Overflow` | `Overflow` opens past the cap when every pool is busy. `Error` refuses. |
| — | `database.rls_setting` | `app.tenant_id` | The PostgreSQL setting that RLS policies read. |
| `TENANCY_READ_HOSTS` | `replicas.read_hosts` | none | Read replicas of every tenant connection, comma-separated: `host`, `host:port` or a URL. A tenant's `data.tenancy_read_hosts` replaces them. |
| `TENANCY_REPLICA_MAX_LAG` | `replicas.max_lag` | none | Seconds of replication lag after which a replica is taken out (PostgreSQL). |
| `TENANCY_REPLICA_FALLBACK` | `replicas.fallback_to_primary` | `true` | With no healthy replica, read from the primary. |
| `TENANCY_REPLICA_CHECK_INTERVAL` | `replicas.check_interval` | `5` | Seconds between health checks. `0` turns automatic checks off. |
| `TENANCY_REPLICA_CHECK_TIMEOUT` | `replicas.check_timeout` | `2` | Seconds a check waits for a replica. |
| `TENANCY_REPLICA_RISE` / `TENANCY_REPLICA_FALL` | `replicas.rise` / `replicas.fall` | `2` / `1` | Passing checks before a down replica is used again / failing checks before an up one is taken out. |
| `TENANCY_REPLICA_SHARED_STATE` | `replicas.shared_state` | `true` | Share health through the central cache store when it is shared between processes (Redis, database). |
| `TENANCY_FAILOVER` | `replicas.failover.mode` | `off` | `off`, `follow` (writes go to whichever server is the primary) or `auto` (`follow`, and promote a replica when the primary fails). See [Primary failover](#primary-failover). |
| `TENANCY_PRIMARY_HOST` | `replicas.failover.primary_host` | the template's host | The preferred primary, `host` or `host:port`. The cluster is it plus `TENANCY_READ_HOSTS`. |
| `TENANCY_FAILOVER_AFTER` | `replicas.failover.after` | `3` | Failed checks of the primary in a row before a replica is promoted. |
| `TENANCY_FAILOVER_MAX_DATA_LOSS` | `replicas.failover.max_data_loss` | none | Bytes of WAL a replica may be missing (against the last position seen on the primary) and still be promoted. |
| `TENANCY_FAILBACK` | `replicas.failover.failback` | `manual` | `auto` switches back to the preferred primary once it is a caught-up replica again. |
| `TENANCY_FAILOVER_FENCE` | `replicas.failover.fence` | `true` | Make a primary that lost the election read-only and end its client sessions. |
| `TENANCY_FAILOVER_REPOINT_REPLICAS` | `replicas.failover.repoint_replicas` | `true` | After a promotion, point the other replicas at the new primary. |
| `TENANCY_CLUSTER_USERNAME` / `TENANCY_CLUSTER_PASSWORD` | `replicas.failover.username` / `password` | the template's | The role that checks, promotes, fences and rewinds. |
| `TENANCY_FAILOVER_CONNECTIONS` | `replicas.failover.connections` | none | More connections to point at the new primary, besides the central and template ones. |
| `TENANCY_FAILOVER_TIMEOUT` | `replicas.failover.timeout` | `30` | Seconds a promotion or switchover waits for replay and promotion. |
| `TENANCY_FAILOVER_SYNC` | `replicas.failover.sync` | `on` under `auto`, else `off` | `on` keeps commits waiting for a replica while one streams (no loss on promotion); `strict` always; `off` leaves `synchronous_standby_names` alone. |
| `TENANCY_FAILOVER_RECHECK_INTERVAL` | `replicas.failover.recheck_interval` | `1` | Seconds between checks while the primary is failing. |
| `TENANCY_FAILOVER_WAIT` | `replicas.failover.wait` | `10` | Seconds a tenant scope waits for a primary while the primary is down (`0`: don't wait). |
| `TENANCY_CACHE_INNER_STORE` | `cache.inner_store` | the default store | The store that the `tenant` store wraps. |
| `TENANCY_CENTRAL_CACHE_STORE` | `cache.central_store` | the inner store | The store that `tenancy::cache::central()` returns. |
| `TENANCY_STORAGE_ROOT` | `storage.local_root` | `storage/tenants` | The parent directory of tenant directories, relative to the base path. |
| `TENANCY_S3_DISK` | `storage.s3_disk` | none | An S3 disk whose bucket tenants share under `tenants/<id>/`. |
| `TENANCY_CENTRAL_BUCKET` | `storage.central_bucket` | none | A bucket that no tenant may claim or purge. |
| `TENANCY_CONCURRENCY` | `concurrency` | `4` | The default number of tenants the CLI and runner process at once. |
| `TENANCY_SIGNING_KEY` | `signing_key` | `APP_KEY` | The HMAC key for signed OAuth `state`. |
| `TENANCY_TENANT` | — | — | Set on a process to run that whole process inside one tenant (`tenants:run` sets it). |
| — | `resolver_cache_ttl` | 60 s | How long resolvers cache a lookup. Misses are cached for at most 5 s. |
| — | `tenants_table`, `domains_table`, `lookups_table`, `tokens_table` | `tenants`, `domains`, `tenant_lookups`, `tenant_impersonation_tokens` | Table names. |

## The tenant context

```rust
tenancy.run(tenant, async {
    tenancy::current_id();          // Some(7)
    tenancy::db::connection()?;     // the tenant's connection
    tenancy.central(async { /* back in central, temporarily */ }).await;
    tenancy.run(other, async { /* tenant 8, then back to 7 */ }).await;
}).await?;                          // back to whatever was current before
```

- The current tenant is a **Tokio task-local**. Concurrent scopes on one task each see their own
  tenant.
- `run` bootstraps **before** the tenant becomes current. If bootstrapper 3 of 4 fails, 2 and 1 are
  reverted, the error says which one failed, and the closure never runs.
- Revert always runs: on success, on error, on panic (the panic is then resumed) and on
  cancellation (a guard reverts in the background).
- `tokio::spawn` doesn't carry task-locals. Use `tenancy::spawn`, which carries the tenant, the
  framework context and the tracing span. To catch stray spawns, put this in your application's
  `clippy.toml`:

  ```toml
  disallowed-methods = [
      { path = "tokio::spawn", reason = "use tenancy::spawn so the task keeps its tenant" },
      { path = "tokio::task::spawn", reason = "use tenancy::spawn so the task keeps its tenant" },
  ]
  ```

- `tenancy::current()`, `current_id()`, `is_tenant()`, `require()` and `scoped::<T>()` read the
  context. `scoped` returns values the bootstrappers left, such as `Overrides` or `TenantDisk`.

## Isolation modes and bootstrappers

| Mode | Bootstrapper | How it isolates |
| --- | --- | --- |
| `database` | `DatabasePerTenant` | Each tenant's own database. Pools live in an LRU registry capped at `max_open_pools`. Only idle pools are evicted. |
| `schema` | `SchemaPerTenant` | One database, one schema per tenant. The search path is the tenant schema, plus an optional shared schema and never `public`. |
| `rls` | `RowLevelSecurity` | One database and shared tables. `RlsMode::SessionPool` (the default) runs `set_config('app.tenant_id', id, false)` when a connection opens. `RlsMode::TransactionLocal` uses only `tenancy::db::transaction`, which runs the `SET LOCAL` equivalent. |
| `hybrid` | `Hybrid` | Per tenant: **shared** tenants use `rls` on the shared database, **dedicated** tenants get their own database. PostgreSQL only. See [Hybrid isolation](#hybrid-isolation). |
| `none` | — | Nothing database-level. Use it with your own bootstrappers. |

For RLS, generate the policies in each tenant-table migration:

```rust
tenancy::rls::enable(tx, &tenancy::rls::Policy::new("notes")).await?;
```

This enables and forces RLS, and creates a `USING` + `WITH CHECK` policy on `tenant_id` against
`NULLIF(current_setting('app.tenant_id', true), '')`. It also defaults `tenant_id` to the setting.
With no tenant set, the table returns nothing and refuses inserts. **Connect as a role without
`SUPERUSER` or `BYPASSRLS`**, or the policies don't apply. The integration tests do exactly that
with a throwaway role.

### Hybrid isolation

For SaaS apps where most tenants are small and a few are large: the small ones share one
database, and each large one gets its own. Set `TENANCY_ISOLATION=hybrid`, write the tenant
migrations for RLS (a tenant column plus `rls::enable`), and declare the tenant tables, parents
first:

```rust
Tenancy::builder(config)
    .default_bootstrappers()               // picks Hybrid
    .tenant_migrations(tenant_migrations())
    .tenant_table("projects")
    .tenant_table("tasks")                 // tasks reference projects
```

- **Placement** is per tenant, in `data.tenancy_placement` (`shared` or `dedicated`), defaulting
  to `TENANCY_HYBRID_DEFAULT`. Choose it when provisioning:
  `Provisioner::new(tenancy).provision(Tenant::new(0).with_placement(Placement::Dedicated))`.
- **One set of migrations** serves both. `tenants:migrate` migrates the shared database once, then
  each dedicated tenant. Dedicated tables keep the same policies, and their connections set
  `app.tenant_id` too, so code and queries are identical in both placements.
- **The shared database** is the template connection's database. The shared migrations run on the
  central connection, so point both at the same database.
- **Moving up:** `tenants:promote --tenant=ID` moves a shared tenant into its own database:
  1. It puts the tenant in maintenance and waits `--settle` seconds (default: the resolver cache
     TTL) so other processes see it.
  2. It creates and migrates the tenant's database.
  3. It copies the tenant's rows table by table in one transaction, keeping their ids, and moves
     each sequence past them.
  4. It checks the counts, then switches the tenant to `dedicated`. This is the commit point.
  5. It waits again, deletes the tenant's shared rows, and ends maintenance.

  If it stops half-way, run it again: before the switch it starts over, and after the switch it
  only finishes the clean-up. It refuses to delete shared rows that changed after the copy. Queue
  workers and scheduled commands don't see maintenance, so pause them for the tenant while it
  moves. The rows are copied in memory, so this suits tenants that are still small.
- **Moving down isn't offered.** Ids generated in a dedicated database can collide with other
  tenants' ids in the shared tables.
- **Purging** a shared tenant deletes its rows from the declared tables, children first, in one
  transaction. Purging a dedicated tenant drops its database.
- **Guards:** deleting shared rows (purge, promote) always filters on the tenant column as well as
  through RLS. It refuses when the role bypasses RLS, and when a table has a `tenancy_isolation`
  policy but isn't declared, because its rows would be left behind.
- **The database role** must have neither `SUPERUSER` nor `BYPASSRLS`, and needs `CREATEDB` to
  create dedicated databases.

Other bootstrappers:

- `ConfigOverrides` maps tenant data or columns onto config keys, for example
  `.map_data("mail.from", "mail_from")`. Timezone and locale are mapped by default. Read the
  values with `tenancy::overrides::<String>("mail.from")`.
- `LogContext` mirrors `tenant_id` into the framework's log context and restores it afterwards.
- `Storage` provides the tenant's disk (see [Files](#files)).

Write your own by implementing `Bootstrapper` (`name`, `bootstrap(&Tenant, &mut Scope)`, and
optionally `revert`).

## Read replicas

Every isolation mode can read from replicas. Set default replicas for every tenant, or give a
tenant its own:

```sh
TENANCY_READ_HOSTS=10.0.0.6,10.0.0.7:6432,postgres://reader:secret@replica-3/app
TENANCY_REPLICA_MAX_LAG=5
```

```rust
Tenant::new(0).with(keys::READ_HOSTS, "big-tenant-replica:5432")  // this tenant only; "" = none
```

- **Entries** work like `DB_READ_HOSTS`. `host` or `host:port` keeps the tenant connection's
  credentials, database and options. A URL brings its own credentials; under database per tenant
  (and for dedicated hybrid tenants) its database is replaced with the tenant's, elsewhere it
  should name the shared database. The template connection's own `DB_READ_HOSTS` are not used
  for tenants.
- **Health** is checked per server: a short-timeout connection and, on PostgreSQL, the
  replication lag (zero when the replica has replayed everything it received). A failing or
  lagging replica is taken out after `TENANCY_REPLICA_FALL` failures and comes back after
  `TENANCY_REPLICA_RISE` passes in a row. A replica is not used until its first check passes.
- **Failover:** with no healthy replica, reads go to the primary (`TENANCY_REPLICA_FALLBACK`).
  Between a replica dying and the next check, reads on it can fail, so keep the check interval
  short (and the connection's `acquire_timeout` reasonable if a host can blackhole).
- **Pools:** `tenancy_db_7` reads from the primary only; `tenancy_db_7_r<fingerprint>` reads from
  one set of healthy replicas. When the set changes, new scopes use the new pool and the old one
  closes when the scopes using it end, so running queries are never cut off.
- **Sticky reads:** the template connection's `sticky` setting applies, so a scope that wrote
  reads its own writes from the primary.
- **Admin paths use the primary:** migrations, seeders, rollbacks, provisioning steps, promotion,
  purges and synced-resource reads. Use `tenancy.run_on_primary(tenant, ..)` (or
  `tenancy::replicas::on_primary`) for your own read-then-write flows.
- **Redis:** when the central cache store is shared between processes (set
  `TENANCY_CENTRAL_CACHE_STORE=redis`), every server and worker sees the same health, and a lock
  lets one process check each replica per interval. With a per-process store, each process
  checks on its own.
- **Checks** start in the background from the bootstraps that need them, at most once per
  interval. `tenancy.replicas().check()` checks now.
- `tenants:replicas` checks every replica and lists its state, lag, last check, the tenants that
  use it and the last error (`--cached` shows the shared state without checking, `--strict` exits
  1 when one is down). Credentials never appear in it, in logs or in cache keys.

On PostgreSQL a replica is also taken out when it isn't streaming from the primary while the
primary answers (it would otherwise serve ever older data with a lag of zero), and when it isn't
in recovery at all (a promoted server still listed as a replica). While the primary is down,
replicas keep serving reads. Grant the app's role `pg_read_all_stats` (or `pg_monitor`) so the
check can see the replication state; without it, that rule is skipped.

Lag is measured on PostgreSQL only; MySQL replicas get the connection check. SQLite ignores
replicas.

## Primary failover

PostgreSQL only. List the servers once, and choose how much the package does when the primary
changes. [`examples/failover`](examples/failover/main.rs) runs all of it on your machine: a
primary and two replicas, a tenant API that keeps taking writes while the primary is killed, and
the metrics endpoint.

On MySQL or MariaDB, leave `TENANCY_FAILOVER` off (the application refuses to start with it on)
and give the package one stable endpoint that your failover tooling moves: a managed service's
writer endpoint, ProxySQL, MySQL Router or a virtual IP. Read hosts and their up/down health
checks still apply (the replication-lag check is PostgreSQL only), and
[retrying](#retrying-interrupted-work) classifies connection errors, deadlocks and read-only
rejections on any backend; the replica and failover tests run on PostgreSQL.

```sh
DATABASE_URL=postgres://app:secret@db-1/app     # the preferred primary (or TENANCY_PRIMARY_HOST)
TENANCY_READ_HOSTS=db-2,db-3                    # its streaming replicas
TENANCY_FAILOVER=auto                           # off | follow | auto
TENANCY_CENTRAL_CACHE_STORE=redis               # auto needs a store every process shares
TENANCY_CLUSTER_USERNAME=failover               # a role allowed to promote and fence
TENANCY_CLUSTER_PASSWORD=...
```

- **`follow`:** every check finds the primary: the server out of recovery on the highest timeline.
  Writes go there: tenant pools (renamed after the primary, so the old pools retire), provisioning,
  migrations, and the central and template connections (and `TENANCY_FAILOVER_CONNECTIONS`). A
  failover done by Patroni, a managed service or a person is followed without a restart.
- **`auto`:** `follow`, plus promotion. When the primary fails `TENANCY_FAILOVER_AFTER` checks in
  a row, one process (under a lock in the shared store) re-checks every server and promotes the
  replica that received the most WAL. It refuses while any replica still streams from the old
  primary (then the primary is alive and only this side can't reach it), when the role can't see
  the replication state, and when the best replica is further behind the last position seen on
  the primary than `TENANCY_FAILOVER_MAX_DATA_LOSS`. Then it points the other replicas at the new
  primary (`primary_conninfo` and a reload) and every process switches to it.
- **Fencing:** a primary that loses (the old one coming back, on an older timeline) is never
  written to. With `TENANCY_FAILOVER_FENCE` it is made read-only (`default_transaction_read_only`)
  and its client sessions are ended, so nothing else writes to it either.
- **Rejoin:** a fenced old primary needs its data directory rewound, and that has to happen on
  its host. Run the agent there (as a service, with the app's environment):
  `tenants:cluster:agent --server db-1:5432 --data-dir /var/lib/postgresql/17/main`. When its
  server is fenced it stops it, runs `pg_rewind` (or, when the WAL that needs is gone, takes a
  fresh copy with `pg_basebackup`), keeps its own `postgresql.conf`, `pg_hba.conf` and
  `pg_ident.conf`, and starts it as a replica, which serves reads once it has caught up. It also
  starts its server when it stopped (a replica as a replica; an old primary only as a replica of
  the new one) and restarts a replica whose settings wait for a restart. `tenants:cluster:rejoin
  --data-dir …` does a single rejoin by hand.
- **Failback:** `tenants:cluster:switchover` moves the primary back to the preferred server (or to
  the replica you name) without losing a write: the current primary turns read-only, the target
  replays everything and is promoted, and the others follow it. Writes fail for the few seconds
  it takes. With `TENANCY_FAILBACK=auto` it runs by itself once the preferred server has been a
  caught-up replica for `TENANCY_REPLICA_RISE` checks. The server it moves away from is fenced
  until it is rejoined.
- **No lost commits:** `TENANCY_FAILOVER_SYNC=on` (the default under `auto`) keeps `synchronous_standby_names = 'ANY 1 (*)'`
  on the primary while a replica streams, so every commit is on a replica before it returns and
  a promotion loses nothing. With no replica streaming it is cleared, so writes carry on (and
  the next promotion could lose what was written alone); `strict` never clears it (no loss ever,
  but writes stop while no replica streams). Commits take one network round trip longer.
- **Short outages:** checks run on a timer in every process (`TENANCY_REPLICA_CHECK_INTERVAL`)
  and when tenant scopes start. Once the primary misses a check, every process re-checks every
  `TENANCY_FAILOVER_RECHECK_INTERVAL` (1 s), so a failover takes about `TENANCY_FAILOVER_AFTER` ×
  1 s. A tenant scope that starts meanwhile waits up to `TENANCY_FAILOVER_WAIT` (10 s) for the
  new primary instead of failing, so requests are slower for a few seconds but succeed.
  Transactions already running on the dead primary still fail; [retry
  them](#retrying-interrupted-work).
- `tenants:cluster [--strict]` shows each server's role, timeline, WAL position and replication
  state, and the last change.

### Recommended setup

For the highest availability with no lost commits: one preferred primary, at least two streaming
replicas (so one can be lost while commits still wait for the other), Redis shared by every app
process, and the agent on every database host.

```sh
# The app (every process)
DATABASE_URL=postgres://app:secret@db-1:5432/app
TENANCY_READ_HOSTS=db-2:5432,db-3:5432
TENANCY_FAILOVER=auto                 # promote by itself; also turns on TENANCY_FAILOVER_SYNC=on
TENANCY_FAILBACK=auto                 # move back to db-1 once it has caught up
TENANCY_CENTRAL_CACHE_STORE=redis     # one promotion across all processes
TENANCY_CLUSTER_USERNAME=failover     # created by tenants:cluster:setup below
TENANCY_CLUSTER_PASSWORD=...
TENANCY_REPLICA_MAX_LAG=10            # stop reading from a replica 10 s behind
# The rest are already the best defaults: checks every 5 s, every 1 s while the primary is
# failing, promotion after 3 failed checks, requests wait up to 10 s for the new primary,
# fencing on, replicas re-pointed.
```

1. Set up streaming replication (`pg_basebackup -R` on each replica, a `replication` line in
   every server's `pg_hba.conf` for the failover role, since any server can become the primary).
2. Once, as a superuser: `tenants:cluster:setup --create-role failover --role-password ...`.
   Restart what it lists (replicas any time; the primary through a switchover).
3. On each database host, run the agent as the `postgres` user under your service manager:
   `tenancy-agent tenants:cluster:agent --server db-1:5432 --data-dir /var/lib/postgresql/17/main`
   (see [Database hosts](#database-hosts-tenancy-agent)).
4. Watch `tenants:cluster --strict` in your monitoring: it exits non-zero when a server is down,
   fenced or not replicating.

What the database side needs:

- Streaming (physical) replicas. Setting them up (`pg_basebackup -R`, `pg_hba.conf` replication
  entries) is yours.
- The rest, once, with a superuser as the cluster role: `tenants:cluster:setup` turns on
  `wal_log_hints` (so an old primary can be rewound), a `wal_keep_size` of 1 GB (so the rewind
  finds its WAL instead of copying everything), a `wal_receiver_timeout` of 5 s (so a vanished
  primary host is noticed quickly), a `wal_sender_timeout` of 5 s (so a vanished replica doesn't
  hold synchronous commits for a minute) and `hot_standby` on every server, and lists what needs a
  restart (the agent restarts replicas; restart the primary in a quiet moment, or switch over,
  restart it and switch back). `--create-role failover --role-password …` also creates a role
  with exactly what failover needs (`REPLICATION`, `pg_read_all_stats`, `pg_signal_backend`,
  `pg_promote`, `pg_reload_conf`, `ALTER SYSTEM` on the settings it changes and the `pg_rewind`
  file functions) to use as `TENANCY_CLUSTER_USERNAME` instead of the superuser.
- With `TENANCY_FAILOVER_SYNC=off`, **promotion can lose the last commits** the old primary made
  and no replica received; `TENANCY_FAILOVER_MAX_DATA_LOSS` bounds how many.

`auto` without a shared store refuses to promote (two processes could promote two different
replicas); `follow` works without one.

## Retrying interrupted work

A failover fails what was running on the old primary. `run_with_retry` runs the work again, in a
new tenant scope (so it gets the new primary's pool), when the error says that is safe:

```rust
use tenancy::retry::Retry;

tenancy
    .run_with_retry(tenant, Retry::new(), || async {
        tenancy::db::connection()?
            .transaction(async |tx| {
                tx.query("INSERT INTO orders (sku) VALUES ($1)").bind(sku.clone()).statement().await?;
                Ok(())
            })
            .await
    })
    .await?;
```

- **Retried:** nothing reached the server or the server undid it: connection refused, pool
  closed or timed out, a read-only rejection from a fenced primary, a server still starting, a
  deadlock or serialization failure.
- **Retried only with `Retry::retry_ambiguous(true)`:** the connection was lost mid-work. If that
  was during `COMMIT`, the work may have committed, so only do this for idempotent work (an
  upsert, a write keyed by an idempotency key).
- **Never retried:** everything else (constraint violations, your own errors).

Work is re-run from the start, so make it one transaction or idempotent, and keep side effects
outside the database (emails, payment calls) out of it. Defaults: 5 attempts, 200 ms doubling to
2 s; `attempts` and `backoff` change them. `tenancy::retry::classify` exposes the classification.

## Metrics

`Tenancy::metrics()` is a snapshot of this process; `tenancy::metrics::prometheus` serves it in
the Prometheus text format:

```rust
route.middleware(CentralOnly::new()).group(|route| {
    route.get("/metrics", tenancy::metrics::prometheus); // behind your monitoring's network
});
```

| Metric | Labels | Meaning |
| --- | --- | --- |
| `tenancy_pools_open`, `tenancy_pools_max` | | Tenant pools open now, and the cap. |
| `tenancy_pool_evictions_total` | | Idle pools closed to make room. |
| `tenancy_replica_up` | `replica` | 1 when the server serves reads. |
| `tenancy_replica_lag_seconds` | `replica` | Lag at the last passing check. |
| `tenancy_replica_check_failures` | `replica` | Failed checks in a row. |
| `tenancy_cluster_role` | `server`, `role` | 1 for each server's role: `primary`, `replica`, `fenced`, `down`. |
| `tenancy_cluster_primary` | `server` | 1 for the server writes go to. |
| `tenancy_cluster_wal_bytes`, `tenancy_cluster_timeline` | `server` | WAL position and timeline. |
| `tenancy_cluster_check_failures` | `server` | Failed checks in a row. |
| `tenancy_failover_auto` | | 1 when this process promotes by itself. |
| `tenancy_failover_promotions_total`, `_switchovers_total`, `_fences_total` | | What this process did. |

Labels are `host:port`, never credentials or tenant ids, so the series count doesn't grow with
tenants. Every process reports its own view: scrape them all and alert on, say,
`max(tenancy_cluster_role{role="down"}) > 0` or `sum(tenancy_cluster_primary) != 1`.

## Database hosts: tenancy-agent

The agent has to run where the data directory is, and the application usually isn't deployed
there. `tenancy-agent` is the package's commands as a binary of their own, configured only by the
environment (the same `DATABASE_URL`, `TENANCY_READ_HOSTS`, `TENANCY_FAILOVER`, `TENANCY_CLUSTER_*`
and Redis settings as the application, or a `.env` in its working directory):

```sh
cargo install laravel-rust-tenants --bin tenancy-agent --features redis
tenancy-agent tenants:cluster:agent --server db-1:5432 --data-dir /var/lib/postgresql/17/main
tenancy-agent tenants:cluster --strict
```

It has none of your tenant migrations, routes or bootstrappers, so run those commands from the
application.

## Identifying tenants

| Resolver | Reads |
| --- | --- |
| `DomainResolver` | The full host, against `domains`. |
| `SubdomainResolver::new(["example.com"])` | The first label under a base domain. |
| `PathResolver::new().segment(0)` | A path segment. |
| `HeaderResolver::new()` | `X-Tenant-Id`, or the header you name with `::header(..)`. |
| `QueryResolver::new()` | `?tenant=`, or the parameter you name with `::param(..)`. |
| `SignedStateResolver::new(key)` | An HMAC-signed OAuth `state` that carries the tenant id. Create it with `.state(id, ttl, extra)`. |
| `LookupResolver::new(source, ..)` / `::header(source, header)` | A `tenant_lookups` row, for example a Stripe account id in a webhook. |
| `Chain::new().then(a).then(b)` | Each resolver in turn, until one decides. |
| `Cached::new(inner, ttl)` | Any resolver, with caching. Store mutations invalidate it, and so do `invalidate_tenant`, `invalidate_host` and `flush_caches`. |

## Middleware

- `InitializeTenancy::new()` resolves the tenant (by default a cached `DomainResolver`) and runs
  the rest of the request inside it.
  - **Not found:** it answers `{"message":"Tenant not found."}` with status 404. It never puts
    database names or errors in the response. Pass `.on_fail(OnFail::respond(..))` for your own
    response.
  - **Maintenance:** it answers 503 with `Retry-After` on **every** tenant route while the tenant
    is in maintenance. The `X-Tenancy-Bypass` header or the `tenancy_bypass` cookie, compared in
    constant time, gets through. Use `.without_maintenance()` to opt a group out.
  - **Universal routes:** with `.universal()`, central hosts pass through in central context.
- `PreventAccessFromCentralDomains` returns 404 for central hosts.
- `CentralOnly` accepts only central hosts and runs the request in explicit central context. It
  checks the host once.

## Tenants, domains and data

```rust
let store = tenancy.store();
let mut tenant = store.find_or_fail(&id).await?;
tenant.set("plan", "pro");                         // the JSON data column
tenant.set_column(&config.custom_columns, "region", "eu")?; // a declared real column
store.save(&tenant).await?;
store.merge_data(&id, patch).await?;               // atomic JSON merge; null removes a key
store.add_domain(&id, "acme.example.com", DomainKind::Frontend, true).await?;
store.set_lookup("stripe", "acct_123", &id).await?;
```

Domains are normalized to lowercase with the port removed. A domain that is central or already
taken is refused.

## Events

Listen with the framework's dispatcher:

```rust
use laravel::event::Event;
use tenancy::events::{PrimaryPromoted, TenantCreated};

Application::configure().with_events(|events, _| {
    events
        .listen(async |event: Event<TenantCreated>| { /* welcome mail, billing... */ })
        .listen(async |event: Event<PrimaryPromoted>| { /* page someone */ });
})
```

| Event | When |
| --- | --- |
| `TenantCreating` | Before the row is written. A listener that fails vetoes the creation. |
| `TenantCreated`, `TenantUpdated`, `TenantDeleting`, `TenantDeleted` | Around the tenant's row. |
| `DomainCreated`, `DomainUpdated`, `DomainDeleted` | Around a domain's row. |
| `TenantProvisioned`, `TenantProvisioningFailed` | After the whole pipeline, or after its compensation. |
| `TenancyInitialized`, `TenancyBootstrapped`, `TenancyEnded` | Around every tenant scope. |
| `PrimaryPromoted`, `PrimarySwitchedOver`, `ServerFenced` | Once, by the process that did it. |
| `PrimaryChanged` | In every process, when the primary it writes to changes. |
| `ReplicaHealthChanged` | In every process, when a server enters or leaves read rotation. |

Events need an application context: code outside one (a bare test) runs without them.

## Provisioning

`Provisioner::new(tenancy).provision(tenant)` runs these steps:

1. `TenantRow` inserts the row and the domains.
2. `Database` creates the database or schema. This runs outside any transaction.
3. `Migrate` runs the tenant migrations. It is skipped for shared databases.
4. `Seed` runs the seeders.
5. The hooks run: `.hook(name, f)` on the provisioner, or `provision_hook` on the builder.

When a step fails, the completed steps are compensated **in reverse**: the database is dropped and
the row is deleted. You then get `ProvisioningFailed { step, compensation }`, which says what was
undone and what couldn't be. `TenantProvisioned` or `TenantProvisioningFailed` is dispatched.

For sign-ups that shouldn't wait, dispatch the queued job:

```rust
ProvisionTenant::new(Tenant::new(0)).domain("acme.example.com", DomainKind::Frontend, true).dispatch().await?;
```

## Purging

```rust
let plan = tenancy::purge::preview(&tenancy, &tenant).await?;   // read-only
println!("{}", plan.lines().join("\n"));
tenancy::purge::purge(&tenancy, &plan, typed_by_operator).await?;
```

- **Confirmation:** the operator must type the tenant id.
- **Refusals:** the purge is refused when the tenant's bucket is the central bucket, another
  tenant's bucket, or any configured disk's bucket. It is also refused when the local root isn't a
  direct child of the tenants root, when the database name has neither a prefix nor a suffix, or
  when the schema is `public`.
- **Stale plans:** `purge` rebuilds the plan itself and refuses when it differs from the one the
  operator saw.
- **Order:**
  1. `TenantDeleting`
  2. domains
  3. cache version bump
  4. files
  5. pools and database or schema
  6. row and lookups
  7. `TenantDeleted`

  Every step is idempotent, so you can re-run a purge that failed half-way.

## Backup and restore

```rust
use tenancy::backup::{self, Tools};

let manifest = backup::backup(&tenancy, &tenant, Path::new("/backups"), &Tools::new()).await?;
backup::restore(&tenancy, &tenant, &Path::new("/backups").join(&manifest.file), false, &Tools::new()).await?;
```

or `tenants:backup --all --dir /backups` and `tenants:restore --tenant 7 --file … [--replace]`.

| Isolation | Backup | Restore |
| --- | --- | --- |
| Database per tenant | `pg_dump -Fc`, `mysqldump --single-transaction`, or SQLite `VACUUM INTO` | `pg_restore`, `mysql`, or the file put back |
| Schema per tenant | `pg_dump --schema` | `pg_restore` (into the same tenant only: the dump names its schema) |
| Hybrid, dedicated tenant | `pg_dump` as the tenant, through its forced row security | `pg_restore` |
| RLS, hybrid shared tenant | refused: its rows share tables with other tenants | |

- Each backup is a data file plus a `.json` manifest, both readable by their owner only.
- A restore refuses a tenant that already has tables unless you pass `replace`. Replacing never
  drops the tenant's data first: PostgreSQL loads into a side database and renames it into place,
  a schema is renamed aside until its replacement has loaded, MySQL loads into a side database
  first (proving the file and the tools) and only then reloads the tenant's own, and SQLite is
  staged and renamed. A corrupt file or a failing tool leaves the tenant as it was.
- Passwords reach the tools through `PGPASSWORD` or a private options file, never the command
  line; TLS mode, root and client certificates and Unix sockets are passed on, so the tools verify
  the server as the application does.
- The tools must be at least as new as the server; `Tools::new().bindir(..)` (or `--bindir`)
  points at them. Put the tenant in maintenance while it is restored.

## Usage and quotas

```rust
use tenancy::usage::{self, Quota};

let usage = usage::measure(&tenancy, &tenant, true).await?; // true: count files too
Quota::unlimited().database_bytes(5 << 30).apply_to(&mut tenant); // kept in the tenant's data
tenancy.store().save(&tenant).await?;
for over in Quota::of(&tenant).check(&usage) {
    println!("{} uses {} of {}", over.resource, over.used, over.limit);
}
```

Database size is `pg_database_size`, MySQL's table and index sizes (cached statistics), the SQLite
file with its WAL, or the total of a tenant schema's relations. Tenants that share tables report
none. Files are a walk of the tenant's directory, or a listing of its bucket or prefix with one
size lookup per object. The package doesn't enforce quotas: check them where you accept uploads or
writes, or run `tenants:usage --all --fail-over-quota` on a schedule.

## Console commands

| Command | Does |
| --- | --- |
| `tenants:list [--type=T]` | Lists tenants, their domains and their maintenance state. |
| `tenants:migrate` | Migrates each selected tenant. With shared isolation, it migrates the shared tables once. With `hybrid`, it migrates the shared database once and then each selected dedicated tenant. |
| `tenants:rollback [--batches=N]` | Rolls back tenant migrations. This needs a `down` registered with `TenancyBuilder::down`. |
| `tenants:seed` | Runs the seeders. |
| `tenants:run <command> [args..]` | Runs any command once per tenant, in a child process with `TENANCY_TENANT` set. |
| `tenants:maintenance on\|off [--message] [--retry-after] [--secret]` | Turns maintenance mode on or off. |
| `tenants:purge --tenant=ID [--dry-run] [--confirm=ID]` | Shows the plan, asks for confirmation, then purges. |
| `tenants:backup --dir DIR [--bindir DIR]` | Backs up the selected tenants. See [Backup and restore](#backup-and-restore). |
| `tenants:restore --tenant=ID --file FILE [--replace] [--bindir DIR]` | Restores one tenant from a backup. |
| `tenants:usage [--files] [--fail-over-quota]` | Database and file usage of the selected tenants, against their quotas. |
| `tenants:promote --tenant=ID [--settle=SECONDS]` | `hybrid` only: moves a shared tenant into its own database. Run it again to resume. |
| `tenants:replicas [--cached] [--strict]` | Checks the read replicas and lists their health. See [Read replicas](#read-replicas). |
| `tenants:cluster [--strict]` | Checks every server and shows the primary, each server's role and the last failover. `--strict` exits 1 when there is no primary, a server is down or fenced, or a replica isn't streaming. See [Primary failover](#primary-failover). |
| `tenants:cluster:switchover [SERVER]` | Moves the primary to a replica (default: the preferred primary) without losing writes. |
| `tenants:cluster:rejoin --data-dir DIR [--bindir DIR] [--source SERVER] [--method auto\|rewind\|clone]` | On a fenced old primary's host: rewinds (or re-copies) it and starts it as a replica. |
| `tenants:cluster:agent --server HOST:PORT --data-dir DIR [--bindir DIR] [--interval S] [--once]` | Runs on each database host: rejoins its server when fenced, starts it when stopped, restarts a replica whose settings wait for a restart. |
| `tenants:cluster:setup [--create-role NAME --role-password PW]` | Turns on the settings failover needs on every server and optionally creates a failover role. |

The flags work like this:

- **Selecting tenants:** `--tenant=ID` (repeatable), `--tenants=a,b`, `--all`, and `--type=T` to
  filter. Nothing selected is an error, and so is an unknown id.
- **Running:** per-tenant commands also take `--concurrency=N` and `--stop-on-failure`. By default
  a failing tenant is reported and the rest **continue**.
- **Exit status:** every run ends with `N succeeded, N failed, N skipped`, and the exit code is `1`
  if anything failed.

`TenantRunner` is the same engine, for your own commands.

## Scheduling

```rust
schedule.command(tenancy::schedule::PerTenant::new("reports:send")
    .of_type("school")          // --type
    .at_tenant_time("08:00")    // the tenant's own timezone, else UTC
    .without_overlapping()      // a lock per tenant, not per task
    .command_line()).every_minute();
```

`--without-overlapping` keeps its locks in the central cache store. Every scheduled run is a
separate process, so that store must be one every process shares (database or Redis).
`tenants:run` refuses `--without-overlapping` when the central store is `memory` or `discard`,
instead of silently never locking.

## Queued jobs

```rust
#[derive(Queueable)]
pub struct SendInvoice { pub tenant: TenantKey, pub invoice_id: i64 }

#[job]
impl SendInvoice {
    fn middleware(&self) -> impl IntoMiddleware { InTenant(self.tenant.clone()) }
    async fn handle(self) -> laravel::Result<()> { /* tenant DB, cache, files, overrides */ }
}
// dispatch: SendInvoice { tenant: TenantKey::current(), invoice_id }.dispatch().await?
```

- The job **carries its tenant explicitly**, and `InTenant` re-enters that tenant on the worker,
  with every bootstrapper. A job whose tenant was deleted is deleted, not retried.
- Use `TenantKey::scoped(..)` or `tenancy::queue::unique_key(..)` for `debounce_id` and lock
  names, so tenants can't debounce each other's jobs. `WithoutOverlapping::new(&tenant, key, ttl)`
  is a per-tenant overlap guard. A job it holds back is released, and the framework counts a
  release as a try, so give such jobs `#[job(tries = 5)]` or similar. The default single try
  fails the job the first time it waits.
- **The queue lives in central.** Inside a tenant scope the default database connection is the
  tenant's, so the provider points every framework store that keeps data in a database and names
  no connection at the central connection: the `database` queue (jobs, failed jobs, batches), the
  `database` cache store and its locks, `database` sessions and feature flags. A job dispatched
  inside a tenant is therefore queued where the worker reads it. Set the store's connection
  yourself to opt out.

## Cache

- **The `tenant` store** (`tenancy::cache::tenant()`) namespaces every key as
  `tenancy:<tenant|central>:v<version>:<key>`.
- **Flushing** never touches other tenants. `flush()` bumps the namespace's version, and
  `tenancy::cache::bump_version(Some(&id))` does the same for any tenant from anywhere.
- **Locks** are per tenant.
- **Central data:** use `tenancy::cache::central()` for data that belongs to no tenant.

## Files

Add the `Storage` bootstrapper, then use `tenancy::storage::disk()?` inside a tenant. Each tenant
gets one of these:

- **A local directory:** `<base>/storage/tenants/<id>`.
- **A shared bucket:** set `TENANCY_S3_DISK`, and the tenant gets `tenants/<id>/` in that disk's
  bucket. The prefix is applied on every call, and paths containing `..` are refused.
- **Its own bucket:** `data.tenancy_storage.bucket`. It may not be the shared bucket, the central
  bucket, or any configured disk's bucket.

`disk()` returns an error outside a tenant scope. It never falls back to the default disk or to the
previous tenant's.

Purging a tenant deletes its objects: everything under `tenants/<id>/` in the shared bucket (never
another tenant's prefix, even one that starts with the same digits), or every object in its own
bucket. **The tenant's own bucket itself is kept**, emptied. Deleting buckets is left to you.

## Broadcasting and rate limits

```rust
#[event(broadcast(private = "tenant.{tenant}.orders.{order_id}"))]
pub struct OrderShipped { pub tenant: String /* tenancy::broadcast::tenant_segment()? */, pub order_id: i64 }

channel.private("tenant.{tenant}.orders.{order}", async |Params((tenant, order)): Params<(String, i64)>, user: Authenticated<User>| {
    tenancy::broadcast::owns(&tenant) && can_see(&user, order).await
});
```

Serve `/broadcasting/auth` behind `InitializeTenancy`. `owns` is false in central context and for
other tenants, so a forgotten check or a missing tenant denies the subscription.

`tenancy::rate_limit::key("login:{ip}")` gives `tenant:7:login:..`, so tenants don't share rate
limit buckets.

## Impersonation

**On the central app**, issue a token:

```rust
let token = impersonation::issue(&tenancy, &tenant.id, &user_id, Grant::default().impersonator(&admin).redirect_to("/")).await?;
```

Then redirect to the tenant's domain with the token.

**On the tenant**, behind `InitializeTenancy`, redeem it once, log the user in, and save the state:

```rust
let redeemed = impersonation::redeem(&tenancy, &token).await?;
auth.login(&user).await?;
impersonation::enter(&session, &redeemed, previous_user_id);
// ... later
let state = impersonation::leave(&session); // log out, sign state.previous_user_id back in
```

- **Storage:** tokens are 256-bit random values, and only their SHA-256 is stored.
- **Validity:** a token works once, until it expires (60 s by default), and only on its own tenant.
- **Session state:** `active` ignores state that was saved for another tenant.

## Syncing resources

```rust
let users = SyncedTable::new("users", "users", "global_id").columns(["name", "email"]);
tenancy::sync::push(&tenancy, &users, &json!(id), &tenant_ids).await?; // central → tenants (upsert or delete)
tenancy::sync::pull(&tenancy, &users, &tenant, &json!(id)).await?;    // tenant → central
```

## Testing

`tenancy::testing` keeps test databases away from real ones:

- **`configure(config, label)`** names every database `lrt_t<id>_<label>_<pid>x<random>`. It is
  unique per run and per test, so parallel tests never collide.
- **`fresh_central`** drops and re-migrates the central database. It refuses unless the database
  name matches the harness pattern.
- **`cleanup_leftovers`** drops databases from earlier runs whose process is gone. It matches the
  exact pattern only.
- **`with_test_tenant(&tenancy, |tenant| ..)`** provisions a tenant, runs the closure, and tears the
  tenant down even when the closure panics.

### Running the tests

```shell
cargo test                                     # PostgreSQL suites; the others skip
scripts/test-services.sh up                    # throwaway MySQL, Redis and MinIO
source target/lrt-services.env
TENANCY_TEST_STRICT=1 cargo test --all-features
scripts/test-services.sh down                  # stops them and deletes their data
cargo clippy --all-targets --all-features -- -D warnings
```

- **PostgreSQL** is used when `pg_isready -h 127.0.0.1` succeeds. Set `TENANCY_TEST_POSTGRES_URL`
  to use another server, or `TENANCY_TEST_SKIP_POSTGRES=1` to skip.
- **MySQL** runs when `TENANCY_TEST_MYSQL_URL` is set (a server URL, no database). **SQLite** always
  runs with the `sqlite` feature, with file databases in a per-run temp directory.
- **Redis** (the queue worker test) needs `TENANCY_TEST_REDIS_URL` and the `redis` feature.
- **S3** needs `TENANCY_TEST_S3_ENDPOINT`, `TENANCY_TEST_S3_KEY` and `TENANCY_TEST_S3_SECRET` and the
  `s3` feature. Point them only at a throwaway server: the test creates and deletes `lrt-*`
  buckets.
- `scripts/test-services.sh up` starts each server as a plain user process on a free port, with its
  data in a temp directory. It installs nothing and starts no system service. It writes the
  variables above to `target/lrt-services.env`.
- **`TENANCY_TEST_STRICT=1`** turns every skip into a failure, and fails unless all features are
  on. A green strict run means every suite ran.
- `tests/process.rs` has no libtest harness: the binary is both the test driver and the
  application that `tenants:run` and `queue:work` start as child processes.

`.github/workflows/ci.yml` runs on every push and pull request:
- **lint:** formatting and clippy, with all features and with each database feature alone;
- **test:** the strict suite against PostgreSQL 17, MySQL 8.4 and Redis 7 service containers, plus
  MinIO built from source (MinIO no longer publishes images or binaries), then the default suite
  with no services.

The suite also runs locally on macOS (PostgreSQL 18, MySQL 26.7, Redis 8.6 and MinIO, as user
processes started by `scripts/test-services.sh`).

## Differences from stancl/tenancy

| Topic | stancl/tenancy | This crate |
| --- | --- | --- |
| Leaving a tenant | `tenancy()->end()` goes back to **central**, even when nested. | `run` and `central` **restore whatever was current before**: the outer tenant, or central. Nesting, errors, panics and cancellation all restore. |
| When the tenant becomes current | `tenancy()->initialize()` sets the tenant, then runs the bootstrappers. A failing bootstrapper leaves a half-initialized tenant. | The tenant becomes current **only after every bootstrapper succeeds**. On failure, the finished ones are reverted and nothing runs. |
| Cache | Tags per tenant, and `Cache::flush()` can flush the whole store. | A `tenant` store **and a separate central store**. Flushing bumps a version, so no tenant can flush another's keys or the shared store. |
| `tenants:migrate` | Stops at the first failing tenant. | **Continues by default**, reports each failure, prints a summary and exits non-zero. Use `--stop-on-failure` to stop instead. |
| Broadcasting | Channels are not tenant-aware by default. | Channels are `tenant.<id>.…` and **fail closed**: `owns` is false without a matching tenant. |
| Queued jobs | Restore the tenant id, while config changed by bootstrappers can leak between jobs on a long-lived worker. | `InTenant` re-runs **every** bootstrapper for the job and reverts them all afterwards, so the database, cache, files, config overrides and log context are restored, then cleaned up. |
| Purge | `$tenant->delete()` with database-deletion jobs. | A preview, a typed confirmation, shared-bucket refusals, and an ordered, idempotent teardown. |
| Context storage | A global singleton. | A task-local, so concurrent requests and concurrent tenants on one task never see each other's tenant. |

## Framework limitations

Laravel Rust 0.4 doesn't allow some of what the design asks for. For each, this crate does the
closest sound thing:

- **Config is immutable at runtime.** Overrides (mail, services, broadcast, timezone, locale) are
  not written into `laravel::config()`. They are resolved per scope into `Overrides`, read with
  `tenancy::scoped::<Overrides>()`, and dropped when the scope ends, so they are always reverted.
  Code that reads the global config directly sees central values.
- **No connection switching for the framework's own default.** Inside a scope the tenant
  connection is the default for `laravel::db` calls via `using_connection`. Model code that names a
  connection explicitly bypasses it.
- **Queued models are restored before job middleware runs.** Model fields of a job are reloaded
  from the central database before `InTenant` runs. Carry ids and load models in `handle`. A job
  without `InTenant` runs in central context.
- **No programmatic command invocation.** `tenants:run` starts a child process per tenant, with
  `TENANCY_TENANT` set, instead of calling the command in-process.
- **The S3 disk's prefix is fixed per disk.** `TenantDisk` applies the tenant prefix itself, below
  the template disk's own `prefix` (`AWS_PREFIX`) in a shared bucket. A tenant's own bucket is used
  from its root. The raw disk (`TenantDisk::raw`) has no tenant prefix.
- **Ids must map one-to-one onto identifiers.** String ids are limited to `[a-z0-9-]`, so a
  tenant's database, schema and directory names can never collide with another tenant's.
- **Migrations are forward-only.** Rollback needs explicit `down` functions registered with the
  builder, and refuses when one is missing.
- **Cache stores have no atomic compare-and-delete.** Releasing a tenant-store lock checks the
  owner, then deletes, which isn't atomic. The rate limiter needs `compare_and_swap`, which the
  wrapper doesn't offer, so rate limits use the central store with tenant-namespaced keys.
- **`Auth` is generic over the application's user model.** Impersonation therefore stops at a
  redeemed token plus session state, and the application performs `auth.login` and `logout`.
- **Trusted hosts.** In production the framework's `TrustHosts` middleware answers `400` for any
  host outside `APP_URL` and the list given to `middleware.trust_hosts([..])`. Subdomain tenants
  work with `"*.example.com"`. A tenant's own custom domain must be in that list too, and the list
  is fixed at startup, so custom domains added at runtime need a redeploy or a restart with an
  updated list.

## License

MIT. See [LICENSE](LICENSE).
