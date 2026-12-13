# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-12-13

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
