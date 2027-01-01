//! Shared PostgreSQL Publication management (`PublicationAdmin` port).

use std::collections::{BTreeMap, BTreeSet};

use dogpaddle_core::ports::PublicationAdmin;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::kernel::spi_tx::run_bgw_tx_fallible;
use crate::kernel::{quote_ident, quote_qualified};

use super::repo::PgCatalogRepo;

#[derive(Debug, Clone, Copy)]
struct PubHeader {
    all_tables: bool,
    all_ops: bool,
}

#[derive(Debug, Clone, Copy)]
struct PubTableFlags {
    no_row_filter: bool,
    no_col_list: bool,
}

impl PubTableFlags {
    const fn is_unfiltered(self) -> bool {
        self.no_row_filter && self.no_col_list
    }
}

fn query_pub_header(
    client: &spi::SpiClient<'_>,
    pub_name: &str,
) -> Result<Option<PubHeader>, spi::Error> {
    let mut rows = client.select(
        "SELECT puballtables,
                (pubinsert AND pubupdate AND pubdelete AND pubtruncate) AS all_ops
         FROM pg_catalog.pg_publication
         WHERE pubname = $1",
        Some(1),
        &[DatumWithOid::from(pub_name)],
    )?;
    let Some(row) = rows.next() else {
        return Ok(None);
    };
    Ok(Some(PubHeader {
        all_tables: row.get::<bool>(1)?.unwrap_or(false),
        all_ops: row.get::<bool>(2)?.unwrap_or(false),
    }))
}

fn query_pub_table_flags(
    client: &spi::SpiClient<'_>,
    pub_name: &str,
) -> Result<BTreeMap<(String, String), PubTableFlags>, spi::Error> {
    let rows = client.select(
        "SELECT pt.schemaname::text,
                pt.tablename::text,
                (pt.rowfilter IS NULL AND pr.prqual IS NULL) AS no_row_filter,
                (pr.prattrs IS NULL) AS no_col_list
         FROM pg_catalog.pg_publication p
         JOIN pg_catalog.pg_publication_tables pt ON pt.pubname = p.pubname
         JOIN pg_catalog.pg_namespace n ON n.nspname = pt.schemaname
         JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename
         LEFT JOIN pg_catalog.pg_publication_rel pr
           ON pr.prpubid = p.oid AND pr.prrelid = c.oid
         WHERE p.pubname = $1",
        None,
        &[DatumWithOid::from(pub_name)],
    )?;
    let mut map = BTreeMap::new();
    for row in rows {
        if let (Some(s), Some(t)) = (row.get::<String>(1)?, row.get::<String>(2)?) {
            map.insert(
                (s, t),
                PubTableFlags {
                    no_row_filter: row.get::<bool>(3)?.unwrap_or(false),
                    no_col_list: row.get::<bool>(4)?.unwrap_or(false),
                },
            );
        }
    }
    Ok(map)
}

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
            let sql = format!(
                "ALTER TABLE {} REPLICA IDENTITY FULL",
                quote_qualified(schema, table)
            );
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
        let sql = format!(
            "ALTER TABLE {} REPLICA IDENTITY DEFAULT",
            quote_qualified(&s, &t)
        );
        client.update(&sql, None, &[])?;
    }
    Ok(())
}

fn create_fresh_publication(
    client: &mut spi::SpiClient<'_>,
    pub_q: &str,
    desired: &BTreeSet<(String, String)>,
) -> Result<(), spi::Error> {
    let desired_vec: Vec<(String, String)> = desired.iter().cloned().collect();
    ensure_streaming_sources_replica_identity_full(client, &desired_vec)?;
    let sql = if desired.is_empty() {
        format!("CREATE PUBLICATION {pub_q}")
    } else {
        let list: Vec<String> = desired
            .iter()
            .map(|(s, t)| quote_qualified(s, t))
            .collect();
        format!("CREATE PUBLICATION {pub_q} FOR TABLE {}", list.join(", "))
    };
    client.update(&sql, None, &[])?;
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
            let (hdr_opt, current) = Spi::connect(|client| {
                let hdr = query_pub_header(client, pub_name)?;
                let map = if hdr.is_some() {
                    query_pub_table_flags(client, pub_name)?
                } else {
                    BTreeMap::new()
                };
                Ok::<_, spi::Error>((hdr, map))
            })
            .map_err(|e| e.to_string())?;

            let Some(hdr) = hdr_opt else {
                return Spi::connect_mut(|client| create_fresh_publication(client, &pub_q, &desired))
                    .map_err(|e| e.to_string());
            };
            if hdr.all_tables {
                return Spi::connect_mut(|client| {
                    client.update(&format!("DROP PUBLICATION {pub_q}"), None, &[])?;
                    create_fresh_publication(client, &pub_q, &desired)
                })
                .map_err(|e| e.to_string());
            }

            let mut to_drop_pairs = Vec::new();
            let mut truly_removed = Vec::new();
            for (pair, flags) in &current {
                if !desired.contains(pair) {
                    to_drop_pairs.push(pair.clone());
                    truly_removed.push(pair.clone());
                } else if !flags.is_unfiltered() {
                    // Strip row filters or column lists by dropping and re-adding cleanly.
                    to_drop_pairs.push(pair.clone());
                }
            }
            let to_add_pairs: Vec<(String, String)> = desired
                .iter()
                .filter(|pair| current.get(*pair).is_none_or(|f| !f.is_unfiltered()))
                .cloned()
                .collect();

            if hdr.all_ops && to_drop_pairs.is_empty() && to_add_pairs.is_empty() {
                return Ok(());
            }

            Spi::connect_mut(|client| {
                if !hdr.all_ops {
                    client.update(
                        &format!(
                            "ALTER PUBLICATION {pub_q} SET (publish = 'insert, update, delete, truncate')"
                        ),
                        None,
                        &[],
                    )?;
                }
                if !to_drop_pairs.is_empty() {
                    let drop_list: Vec<String> = to_drop_pairs
                        .iter()
                        .map(|(s, t)| quote_qualified(s, t))
                        .collect();
                    client.update(
                        &format!("ALTER PUBLICATION {pub_q} DROP TABLE {}", drop_list.join(", ")),
                        None,
                        &[],
                    )?;
                    if !truly_removed.is_empty() {
                        reset_unreferenced_streaming_replica_identity(client, Some(&truly_removed))?;
                    }
                }
                if !to_add_pairs.is_empty() {
                    ensure_streaming_sources_replica_identity_full(client, &to_add_pairs)?;
                    let add_list: Vec<String> = to_add_pairs
                        .iter()
                        .map(|(s, t)| quote_qualified(s, t))
                        .collect();
                    client.update(
                        &format!("ALTER PUBLICATION {pub_q} ADD TABLE {}", add_list.join(", ")),
                        None,
                        &[],
                    )?;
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
            let (hdr_opt, published) = Spi::connect(|client| {
                let hdr = query_pub_header(client, pub_name)?;
                let map = if hdr.is_some() {
                    query_pub_table_flags(client, pub_name)?
                } else {
                    BTreeMap::new()
                };
                Ok::<_, spi::Error>((hdr, map))
            })
            .map_err(|e| e.to_string())?;

            let Some(hdr) = hdr_opt else {
                return Err(format!("shared publication '{pub_name}' does not exist"));
            };
            if !hdr.all_ops {
                return Err(format!(
                    "shared publication '{pub_name}' must enable insert, update, delete, and truncate"
                ));
            }
            for (schema, table) in tables {
                let Some(flags) = published.get(&(schema.clone(), table.clone())) else {
                    return Err(format!(
                        "source table '{schema}.{table}' is not yet published in '{pub_name}'"
                    ));
                };
                if !flags.no_row_filter {
                    return Err(format!(
                        "source table '{schema}.{table}' in '{pub_name}' has a publication row filter"
                    ));
                }
                if !flags.no_col_list {
                    return Err(format!(
                        "source table '{schema}.{table}' in '{pub_name}' has a publication column list"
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
