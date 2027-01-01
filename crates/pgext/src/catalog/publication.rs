//! Shared PostgreSQL Publication management (`PublicationAdmin` port).

use std::collections::BTreeSet;

use dogpaddle_core::ports::PublicationAdmin;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::kernel::spi_tx::run_bgw_tx_fallible;

use super::repo::PgCatalogRepo;
use crate::kernel::{quote_ident, quote_qualified};

pub(super) fn ensure_streaming_sources_replica_identity_full(
    client: &mut spi::SpiClient<'_>,
    tables: &[(String, String)],
) -> Result<(), spi::Error> {
    for (schema, table) in tables {
        let needs_full = client
            .select(
                "SELECT 1
                 FROM dogpaddle.views v
                 JOIN pg_catalog.pg_namespace n ON n.nspname = v.target_schema
                 JOIN pg_catalog.pg_class c
                   ON c.relnamespace = n.oid AND c.relname = v.target_table
                 WHERE v.target_schema = $1
                   AND v.target_table = $2
                   AND c.relreplident <> 'f'
                   AND NOT EXISTS (
                       SELECT 1 FROM pg_catalog.pg_index i
                       WHERE i.indrelid = c.oid AND i.indisprimary
                   )",
                Some(1),
                &[
                    DatumWithOid::from(schema.as_str()),
                    DatumWithOid::from(table.as_str()),
                ],
            )?
            .next()
            .is_some();
        if needs_full {
            let sql = format!("ALTER TABLE {} REPLICA IDENTITY FULL", quote_qualified(schema, table));
            client.update(&sql, None, &[])?;
        }
    }
    Ok(())
}

fn reset_unreferenced_streaming_replica_identity(
    client: &mut spi::SpiClient<'_>,
    dropped: Option<&[(String, String)]>,
) -> Result<(), spi::Error> {
    let rows = client.select(
        "SELECT v.target_schema::text, v.target_table::text
         FROM dogpaddle.views v
         JOIN pg_catalog.pg_namespace n ON n.nspname = v.target_schema
         JOIN pg_catalog.pg_class c
           ON c.relnamespace = n.oid AND c.relname = v.target_table
         WHERE c.relreplident = 'f'
           AND NOT EXISTS (
               SELECT 1
               FROM dogpaddle.view_sources s
               JOIN dogpaddle.views d ON d.view_id = s.view_id
               WHERE s.source_schema = v.target_schema
                 AND s.source_table = v.target_table
                 AND d.status <> 'dropping'
           )",
        None,
        &[],
    )?;
    let mut to_reset = Vec::new();
    for row in rows {
        let (Some(s), Some(t)) = (row.get::<String>(1)?, row.get::<String>(2)?) else {
            continue;
        };
        if dropped.is_none_or(|list| list.iter().any(|(ds, dt)| ds == &s && dt == &t)) {
            to_reset.push((s, t));
        }
    }
    for (s, t) in to_reset {
        let sql = format!("ALTER TABLE {} REPLICA IDENTITY DEFAULT", quote_qualified(&s, &t));
        client.update(&sql, None, &[])?;
    }
    Ok(())
}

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
                let desired_vec: Vec<(String, String)> = desired.iter().cloned().collect();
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
                    ensure_streaming_sources_replica_identity_full(client, &desired_vec)?;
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

            let to_add_pairs: Vec<(String, String)> =
                desired.difference(&current).cloned().collect();
            let to_drop_pairs: Vec<(String, String)> =
                current.difference(&desired).cloned().collect();
            let to_add: Vec<String> = to_add_pairs
                .iter()
                .map(|(s, t)| quote_qualified(s, t))
                .collect();
            let to_drop: Vec<String> = to_drop_pairs
                .iter()
                .map(|(s, t)| quote_qualified(s, t))
                .collect();

            if to_add.is_empty() && to_drop.is_empty() {
                return Ok(());
            }

            Spi::connect_mut(|client| {
                if !to_add.is_empty() {
                    ensure_streaming_sources_replica_identity_full(client, &to_add_pairs)?;
                    let sql = format!("ALTER PUBLICATION {pub_q} ADD TABLE {}", to_add.join(", "));
                    client.update(&sql, None, &[])?;
                }
                if !to_drop.is_empty() {
                    let sql = format!(
                        "ALTER PUBLICATION {pub_q} DROP TABLE {}",
                        to_drop.join(", ")
                    );
                    client.update(&sql, None, &[])?;
                    reset_unreferenced_streaming_replica_identity(client, Some(&to_drop_pairs))?;
                }
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        })
    }

    fn verify_tables_published(
        &self,
        pub_name: &str,
        tables: &[(String, String)],
    ) -> Result<(), String> {
        if tables.is_empty() {
            return Ok(());
        }
        run_bgw_tx_fallible(|| {
            let published: BTreeSet<(String, String)> = Spi::connect(|client| {
                let rows = client.select(
                    "SELECT schemaname::text, tablename::text
                     FROM pg_catalog.pg_publication_tables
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

            for (schema, table) in tables {
                if !published.contains(&(schema.clone(), table.clone())) {
                    return Err(format!(
                        "source table '{schema}.{table}' is not yet published in '{pub_name}'"
                    ));
                }
            }
            Ok(())
        })
    }

    fn drop_shared_publication(&self, pub_name: &str) -> Result<(), String> {
        let pub_q = quote_ident(pub_name);
        run_bgw_tx_fallible(|| {
            Spi::connect_mut(|client| {
                client.update(&format!("DROP PUBLICATION IF EXISTS {pub_q}"), None, &[])?;
                if super::repo::catalog_exists()? {
                    reset_unreferenced_streaming_replica_identity(client, None)?;
                }
                Ok::<_, spi::Error>(())
            })
            .map_err(|e| e.to_string())
        })
    }
}
