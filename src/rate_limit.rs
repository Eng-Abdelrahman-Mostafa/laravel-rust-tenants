//! Tenant-namespaced rate-limit keys.
//!
//! Rate limits keyed only on a user id or an IP are shared by every tenant: user 7 of tenant A and
//! user 7 of tenant B exhaust the same bucket, and one tenant's traffic can lock out another's.
//! Build keys with [`key`]:
//!
//! ```ignore
//! use laravel::rate_limit::{self, Limit};
//!
//! rate_limit::attempt(&tenancy::rate_limit::key(format!("login:{ip}")), Limit::per_minute(5)).await??;
//! ```
//!
//! The rate limiter stores its counters with `compare_and_swap`, which the `tenant` cache store
//! doesn't offer, so limits live in the central store and the tenant is part of the key instead.

/// `tenant:<id>:<key>` inside a tenant scope, `central:<key>` outside.
#[must_use]
pub fn key(key: impl std::fmt::Display) -> String {
    crate::queue::unique_key(key)
}
