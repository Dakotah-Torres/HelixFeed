//! HelixFeed v2. One binary per job (see `src/bin/`), each backed by one module here.
//! Only `config` and `db` are shared between programs. docs/v2/overview.md has the map.

pub mod collector;
pub mod config;
pub mod db;
pub mod partitions;
