//! Batched `UNNEST` and keyed `UPSERT` SPI target-table writer implementing `DeltaSink`.

mod apply;
mod bind;
mod spi_sink;
mod sql;

pub use spi_sink::SpiDeltaSink;
