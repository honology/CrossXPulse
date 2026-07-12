//! Library surface of the collector binary: config resolution, the
//! bearer-auth interceptor, and serving glue, shared with the integration
//! tests.

pub mod admin;
pub mod auth;
pub mod config;
pub mod relay_ingest;
pub mod serve;
pub mod tenants;
