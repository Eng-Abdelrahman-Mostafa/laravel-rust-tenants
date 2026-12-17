# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.5.0] - 2026-12-17

### Changed

- **Requires `laravel-rust` 0.4** (was 0.3). Cargo can't build one application against two
  `laravel-rust` versions, so this is a breaking release: applications that stay on
  `laravel-rust` 0.3 keep `laravel-rust-tenants` 0.4.
- Tenant files in a shared S3 bucket nest under the template disk's `prefix` (Laravel Rust 0.4's
  `AWS_PREFIX` / `S3Disk::prefix`), at `<prefix>/tenants/<id>/`. A tenant's own bucket is used
  from its root, as before, even when the template disk has a prefix.

### Upgrading from 0.4

1. In `Cargo.toml`, set `laravel-rust = "=0.4.0"` (and any `laravel-rust-*` crates you name
   directly to `=0.4.0`) and `laravel-rust-tenants = "0.5"`.
2. Work through the [Laravel Rust 0.4 upgrade guide](https://github.com/laravel/rust-framework/blob/v0.4.0/docs/upgrade.md#v0-4-0)
   for your own code. This crate's public API is unchanged.
3. If you set `AWS_PREFIX` on the disk named by `TENANCY_S3_DISK`, tenant files in the shared
   bucket move under that prefix. Copy existing objects from `tenants/` to `<prefix>/tenants/`, or
   leave the prefix unset on that disk.
4. Dependents: use `laravel-rust-moneyable` 0.2, `laravel-rust-subscriptions` 0.3 and
   `laravel-rust-mcp-guard` 0.2, which are built on the same versions.

## [0.4.1] - 2026-12-17

### Changed

- Documentation only: the package logo on docs.rs and in the README, and the Support section
  moved to the top of the README.

## [0.4.0] - 2026-12-17

### Added

- Failover events: `PrimaryPromoted`, `PrimarySwitchedOver` and `ServerFenced` (once, by the
  process that acted), `PrimaryChanged` and `ReplicaHealthChanged` (in every process).
- Metrics: `Tenancy::metrics()` and `tenancy::metrics::prometheus`, a Prometheus endpoint with
  pools, replica health and lag, each server's role, timeline and WAL position, and this
  process's promotions, switchovers and fences. Servers are labelled `host:port` only.
- `Tenancy::run_with_retry` and `tenancy::retry`: work interrupted by a failover runs again in a
  new tenant scope when the error left nothing behind; a connection lost mid-work (maybe at
  `COMMIT`) is retried only for work marked idempotent.
- `tenancy::backup` and `tenants:backup` / `tenants:restore`: one tenant to a dump plus a manifest
  (`pg_dump`, `mysqldump`, SQLite `VACUUM INTO`), for database-per-tenant, schema-per-tenant and
  dedicated hybrid tenants. Restore refuses live data unless told to replace it, and replacing
  never drops the tenant's data before the backup has loaded. Passwords and TLS settings reach the
  tools without the command line.
- `tenancy::usage` and `tenants:usage`: a tenant's database or schema size and its files, against
  a `Quota` kept in its data (`--fail-over-quota` for scheduled checks).
- `tenancy-agent`: the package's commands as a standalone binary for database hosts
  (`cargo install laravel-rust-tenants --bin tenancy-agent --features redis`).
- `DatabaseAdmin::rename_database` (PostgreSQL).
- `examples/failover`: a tenant API on a local primary and two replicas that keeps taking writes
  while the primary is killed.

### Changed

- **Breaking:** public settings, statuses, reports, roles and events are `#[non_exhaustive]`.
  Build settings from `TenancyConfig::from_env` or `Default` and change fields; match enums with
  a wildcard arm. New fields and variants can then arrive in minor releases.
- **Breaking:** `TENANCY_FAILOVER=follow|auto` on a MySQL or SQLite template stops the
  application at boot; it used to log a warning and do nothing.

### Fixed

- A replica promoted while it carried `synchronous_standby_names` (rejoined or cloned from a
  primary that had it) held every commit waiting for a replica that wasn't there, when no other
  replica was left. Synchronous replication is now settled on the new primary right after the
  promotion.
- Right after a promotion, the cluster statuses showed the new primary as a replica until the
  next check.
- Dropping a SQLite tenant database failed when a closing pool removed the WAL first.

### Tests

- Lifecycle events fire once, in order, and a `TenantCreating` listener vetoes the creation;
  failover events through a real promotion, fence and switchover.
- Every resolver over real HTTP; string and UUID ids and custom columns on PostgreSQL, MySQL and
  SQLite; the log context set and restored.
- Writes retried onto the promoted replica; the primary killed between a write and its `COMMIT`.
- Backups and restores on every backend, for schemas and dedicated hybrid tenants, and a corrupt
  backup that must leave the tenant as it was; MySQL dumps on a GTID server.
- The standalone agent binary restarting a stopped replica.

## [0.3.0] - 2026-12-14

0.2.0 was never published to crates.io; its changes ship in this release.

### Added

- Primary failover for PostgreSQL (`TENANCY_FAILOVER`):
  - `follow` finds the primary among the configured servers (`TENANCY_PRIMARY_HOST` plus
    `TENANCY_READ_HOSTS`) and sends writes there: tenant pools, provisioning, migrations, and the
    central and template connections;
  - `auto` also promotes the replica with the most WAL after `TENANCY_FAILOVER_AFTER` failed
    checks, once across processes (a lock in the shared central cache store), never while a
    replica still streams from the old primary, and within `TENANCY_FAILOVER_MAX_DATA_LOSS`;
    the other replicas are pointed at the new primary;
  - a primary that loses the election is fenced (read-only, sessions ended) and never written to;
  - `tenants:cluster`, `tenants:cluster:switchover` (failback without losing writes, also
    automatic with `TENANCY_FAILBACK=auto`) and `tenants:cluster:rejoin` (`pg_rewind`, or a fresh
    copy when the WAL is gone);
  - cluster checks on a timer in every process, every second while the primary is failing;
  - `TENANCY_FAILOVER_SYNC=on|strict` manages `synchronous_standby_names` on the primary so a
    promotion loses no commit (`on` stops waiting while no replica streams);
  - tenant scopes that start while the primary is down wait up to `TENANCY_FAILOVER_WAIT` for the
    new one instead of failing;
  - `tenants:cluster:agent`, run on each database host, rejoins a fenced old primary, starts a
    stopped server in its proper role and restarts replicas whose settings need it;
  - `tenants:cluster:setup` applies the server settings failover needs and can create a
    least-privilege failover role.

### Changed

- `TENANCY_FAILOVER_SYNC` defaults to `on` when `TENANCY_FAILOVER=auto` and it isn't set; set it
  to `off` to keep asynchronous commits.
- `tenants:cluster --strict` also fails when a replica isn't streaming.

### Fixed

- A replica that stopped streaming from a primary that is up is taken out of rotation; before, it
  reported a lag of zero and kept serving stale reads.
- A server listed as a replica but out of recovery (promoted) is taken out of rotation.

### Tests

- A real primary and two streaming replicas: an outside promotion followed and the old primary
  fenced and re-copied; a partition that must not promote; the primary killed and exactly one
  replica promoted by two monitors through Redis; the other replica following it; the old
  primary rewound by the host agent and switched back to without losing a write; a request held
  through the failover; synchronous replication turned on and off with the replica; the setup
  command and its role; a stopped replica started by its agent.

## [0.2.0] - 2026-12-14

### Added

- Read replicas for tenant connections, in every isolation mode:
  - default replicas (`TENANCY_READ_HOSTS`) and per-tenant ones (`data.tenancy_read_hosts`);
  - URL entries pointed at the tenant's own database under database per tenant;
  - health checks with a timeout and, on PostgreSQL, replication lag
    (`TENANCY_REPLICA_MAX_LAG`), with rise/fall hysteresis;
  - failover to the primary when no replica is healthy (`TENANCY_REPLICA_FALLBACK`);
  - a pool per set of healthy replicas, so a change never cuts off running queries; the
    superseded pool closes when its last scope ends;
  - health shared and checks coordinated through the central cache store when it is shared
    (Redis, database);
  - the `tenants:replicas` command;
  - `Tenancy::run_on_primary` and `replicas::on_primary`.
- `ConnectionRegistry::acquire_variant`, `retire`, `forget_family` and `variants`.

### Changed

- Migrations, seeders, rollbacks, provisioning steps and synced-resource reads always use the
  primary.
- `DatabaseAdmin::close_pools` closes every variant of a tenant's connections.

### Tests

- A real PostgreSQL primary and streaming replica built with `initdb` and `pg_basebackup`: the
  replica is killed, restarted and rejoins, and lags past the limit; per-tenant overrides and URL
  entries; shared health between two monitors through Redis. CI runs it too.

## [0.1.0] - 2026-12-14

### Added

- `Tenant` and `Domain` models with central migrations:
  - bigint, string or UUID tenant ids;
  - a tenant type, custom columns, and a JSON `data` column with an atomic merge;
  - several typed domains per tenant;
  - lookups for webhooks.
- A task-local tenant context:
  - re-entrant `run` and `central` that restore the outer context;
  - a tenant becomes current only after every bootstrapper succeeds, and the finished ones are
    rolled back when a later one fails;
  - revert on error, panic and cancellation;
  - `tenancy::spawn`.
- The `Bootstrapper` trait, with these built-ins:
  - database per tenant, with an LRU pool registry and a cap;
  - schema per tenant;
  - PostgreSQL row-level security, with a session or transaction-local setting and a policy
    generator;
  - config overrides, log context and storage.
- Resolvers:
  - domain, subdomain, path, header, query;
  - signed OAuth state and lookup table;
  - chains, and a cache with invalidation.
- Middleware:
  - `InitializeTenancy`, with a JSON 404, maintenance on every tenant route with a bypass secret,
    and universal routes;
  - `PreventAccessFromCentralDomains` and `CentralOnly`.
- Lifecycle events for tenants, domains and the tenancy context.
- Provisioning:
  - one pipeline with compensation in reverse, and `CREATE DATABASE` outside transactions;
  - hooks, and the queued `ProvisionTenant` job.
- Safe purge: a preview, typed confirmation, reserved-bucket refusals, plan re-validation, and an
  ordered, idempotent teardown.
- Console commands:
  - `tenants:list`, `tenants:migrate`, `tenants:rollback`, `tenants:seed`, `tenants:run`,
    `tenants:maintenance` and `tenants:purge`;
  - shared selection flags, failure isolation, bounded concurrency, summaries and exit codes;
  - the reusable `TenantRunner`.
- Per-tenant scheduling with a type filter, the tenant's own timezone and per-tenant overlap locks.
- Queue support: the `InTenant` job middleware, `TenantKey`, tenant-scoped unique keys, and
  `WithoutOverlapping`.
- Cache: a tenant-scoped `tenant` store with versioned flushes and locks, plus an explicit central
  store.
- Per-tenant files: a local root, a prefix in a shared S3 bucket, or the tenant's own bucket.
  Access fails closed outside a tenant.
- Broadcasting channel helpers with fail-closed ownership checks, and tenant-namespaced rate-limit
  keys.
- Impersonation: one-time hashed tokens bound to a tenant, and session state that is saved and
  restored.
- Resource syncing between central and tenant tables.
- A test harness:
  - per-run database names and a guarded central fresh migrate;
  - cleanup of leftovers by exact pattern;
  - `with_test_tenant`.
- A minimal example application.

- Hybrid isolation (`TENANCY_ISOLATION=hybrid`, PostgreSQL). Each tenant is either **shared**,
  with its rows in one database isolated by row-level security, or **dedicated**, with a database
  of its own. The placement is stored in `data.tenancy_placement` and defaults to
  `TENANCY_HYBRID_DEFAULT`. It comes with:
  - a `Hybrid` bootstrapper;
  - `TenancyBuilder::tenant_table` to declare the tenant tables;
  - placement-aware provisioning, `tenants:migrate` / `tenants:rollback` and purge;
  - `tenants:promote` (`tenancy::hybrid::promote`), which moves a shared tenant into its own
    database and can be resumed after a failure.

  Deleting shared rows refuses a role that bypasses row-level security, and refuses when a policy
  table isn't declared.

### Fixed before the first release

- A job dispatched inside a tenant was written to the **tenant's** `jobs` table, which no worker
  reads. The `database` queue driver resolves "the default connection" at push time, and inside a
  tenant scope that is the tenant's. The provider now points every framework store that keeps
  data in a database and names no connection at the central connection: queue jobs, failed jobs
  and batches, the `database` cache store and its locks, `database` sessions, and feature flags.
- `tenants:run --without-overlapping` with a `memory` or `discard` central cache store never
  locked anything, because each run is its own process. It now refuses with an error.
- `tenancy::testing::fresh_central` refused SQLite central databases (it read the `.sqlite`
  extension as part of the name).
- `Tenancy::run` and `Tenancy::central` copied the caller's future through several wrappers, so a
  large future (an S3 call) overflowed a 2 MiB stack in debug builds. They now box it once.
- Dropping a SQLite tenant database (purge, teardown) removed the `.sqlite` file but left its
  `-wal` and `-shm` files, and the WAL can still hold the tenant's rows. All companion files are
  now removed.
- `cleanup_leftovers` treated a live test process of another user as dead (`kill -0` fails with
  "Operation not permitted") and could drop its databases.

### Changed

- `WithoutOverlapping` documents that a release counts as a try, so jobs that use it need
  `tries > 1`.
- The docs state that purging a tenant with its own bucket empties the bucket and keeps it.

### Tests

- The database-per-tenant suite runs against PostgreSQL, MySQL and SQLite (file databases). It
  covers isolation, the central store, provisioning with compensation, purge, every CLI command,
  `tenants:rollback` (including the refusal without every down), `tenants:seed`, sync,
  impersonation tokens and `cleanup_leftovers` (exact matches only, 8 near-misses kept).
- `tests/process.rs` (no libtest harness) covers:
  - `tenants:run` as real child processes;
  - `--tenant-time` with the framework's injectable clock, in UTC, +05:30 and +09:00 tenants;
  - `--without-overlapping` across processes;
  - a real `queue:work` worker on the `database` driver (PostgreSQL) and on Redis: tenant jobs
    with their config overrides, central restored between jobs, jobs without `InTenant` in
    central, jobs of deleted tenants dropped, and `WithoutOverlapping` per tenant.
- Real HTTP requests cover universal routes, `PreventAccessFromCentralDomains`, and
  `/broadcasting/auth` with a signing connection: the matching tenant is allowed, while another
  tenant and no tenant are denied.
- S3 against MinIO covers the tenant prefix (`tenants/1` vs `tenants/10`), a tenant's own bucket,
  the bucket guards, and purge.
- `scripts/test-services.sh` starts throwaway MySQL, Redis and MinIO servers as user processes.
  `TENANCY_TEST_STRICT=1` turns skips into failures. A GitHub Actions workflow runs the strict
  suite against service containers; it has not run yet.
- A real `schedule:run` starts a registered `PerTenant` command line for every tenant.
