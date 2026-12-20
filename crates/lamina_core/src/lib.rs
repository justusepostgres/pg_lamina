//! Pure-Rust storage codecs, granule-pruning indexes, and core aggregation kernels
//! extracted from `pg_lamina` for formal verification with Verus.

pub mod agg;
pub mod codec;
pub mod filter_zm;
pub mod format;
pub mod index;
pub mod tx_protocol;
pub mod writer_core;
