//! Shared PostgreSQL Publication management (`PublicationAdmin` port).

use std::collections::BTreeSet;

use dogpaddle_core::ports::PublicationAdmin;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::kernel::spi_tx::run_bgw_tx_fallible;

use super::repo::PgCatalogRepo;
use crate::kernel::{quote_ident, quote_qualified};

impl PublicationAdmin for PgCatalogRepo {
    fn ensure_shared_publication(
        &self,
        pub_name: &str,
        tables: &[(String, String)],
    ) -> Result<(), String> {
        let pub_q = quote_ident(pub_name);
        let desired: BTreeSet<(String, String)> = tables.iter().cloned().collect();

        run_bgw_tx_fallible(|| {
            let exists = Spi::connect(|client| {
                let mut rows = client.select(
                    "SELECT 1 FROM pg_publication WHERE pubname = $1",
                    Some(1),
                    &[DatumWithOid::from(pub_name)],
                )?;
                Ok::<_, spi::Error>(rows.next().is_some())
            })
            .map_err(|e| e.to_string())?;

            if !exists {
                let sql = if desired.is_empty() {
                    format!("CREATE PUBLICATION {pub_q}")
                } else {
                    let list: Vec<String> = desired
                        .iter()
                        .map(|(s, t)| quote_qualified(s, t))
                        .collect();
                    format!("CREATE PUBLICATION {pub_q} FOR TABLE {}", list.join(", "))
                };
                return Spi::connect_mut(|client| {
                    client.update(&sql, None, &[])?;
                    Ok::<_, spi::Error>(())
                })
                .map_err(|e| e.to_string());
            }

            let current: BTreeSet<(String, String)> = Spi::connect(|client| {
                let rows = client.select(
                    "SELECT schemaname::text, tablename::text
                     FROM pg_publication_tables
                     WHERE pubname = $1",
                    None,
                    &[DatumWithOid::from(pub_name)],
                )?;
                let mut set = BTreeSet::new();
                for row in rows {
                    if let (Some(s), Some(t)) = (row.get::<String>(1)?, row.get::<String>(2)?) {
                        set.insert((s, t));
                    }
                }
                Ok::<_, spi::Error>(set)
            })
            .map_err(|e| e.to_string())?;

            let to_add: Vec<String> = desired
                .difference(&current)
                .map(|(s, t)| quote_qualified(s, t))
                .collect();
            let to_drop: Vec<String> = current
                .difference(&desired)
                .map(|(s, t)| quote_qualified(s, t))
                .collect();

            if to_add.is_empty() && to_drop.is_empty() {
                return Ok(());
            }

            Spi::connect_mut(|client| {
                if !to_add.is_empty() {
                    let sql = format!("ALTER PUBLICATION {pub_q} ADD TABLE {}", to_add.join(", "));
                    client.update(&sql, None, &[])?;
                }
                if !to_drop.is_empty() {
                    let sql = format!(
                        "ALTER PUBLICATION {pub_q} DROP TABLE {}",
                        to_drop.join(", ")
                    );
                    client.update(&sql, None, &[])?;
                }
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        })
    }

    fn drop_shared_publication(&self, pub_name: &str) -> Result<(), String> {
        let pub_q = quote_ident(pub_name);
        run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(&format!("DROP PUBLICATION IF EXISTS {pub_q}"), None, &[])?;
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        })
    }
}
