//! Extension metadata catalog (`dogpaddle.views`) and fail-closed Phase 1
//! source table validation.

use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

pgrx::extension_sql!(
    r#"
CREATE SCHEMA IF NOT EXISTS dogpaddle;

CREATE TABLE IF NOT EXISTS dogpaddle.views (
    view_id          BIGSERIAL PRIMARY KEY,
    view_name        TEXT NOT NULL UNIQUE,
    target_schema    TEXT NOT NULL,
    target_table     TEXT NOT NULL,
    slot_name        TEXT NOT NULL UNIQUE,
    publication_name TEXT NOT NULL UNIQUE,
    definition_json  JSONB NOT NULL,
    status           TEXT NOT NULL,
    applied_lsn      PG_LSN,
    checkpoint_lsn   PG_LSN,
    checkpoint_uuid  TEXT,
    last_error       TEXT,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
"#,
    name = "dogpaddle_catalog_schema",
    bootstrap
);

/// Phase 1 hardcoded MVP view definition persisted in `dogpaddle.views.definition_json`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MvpViewDef {
    pub kind: String,
    pub customers_schema: String,
    pub customers_table: String,
    pub customers_relid: u32,
    pub orders_schema: String,
    pub orders_table: String,
    pub orders_relid: u32,
}

/// Full view catalog row loaded by Supervisor / View BGWs.
#[derive(Debug, Clone)]
pub struct ViewRecord {
    pub view_id: i64,
    pub view_name: String,
    pub target_schema: String,
    pub target_table: String,
    pub slot_name: String,
    pub publication_name: String,
    pub def: MvpViewDef,
    pub status: String,
    #[allow(dead_code)]
    pub applied_lsn: Option<String>,
}

/// Lightweight view status used by the Supervisor BGW scheduling loop.
#[derive(Debug, Clone)]
pub struct ViewScheduleEntry {
    pub view_id: i64,
    pub view_name: String,
    pub status: String,
    pub slot_name: String,
    pub publication_name: String,
    pub target_schema: String,
    pub target_table: String,
}

/// Safely double-quote a PostgreSQL identifier.
pub fn quote_ident(ident: &str) -> String {
    let mut out = String::with_capacity(ident.len() + 2);
    out.push('"');
    for ch in ident.chars() {
        if ch == '"' {
            out.push('"');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

/// Format `"schema"."table"`.
pub fn quote_qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

/// Split `"schema.table"` or `"table"` (defaulting to `"public"`).
pub fn parse_qualified_name(raw: &str) -> Result<(String, String), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("table name must not be empty".to_string());
    }
    if let Some((schema, table)) = trimmed.split_once('.') {
        if schema.is_empty() || table.is_empty() || table.contains('.') {
            return Err(format!("invalid qualified table name '{raw}'"));
        }
        Ok((schema.to_string(), table.to_string()))
    } else {
        Ok(("public".to_string(), trimmed.to_string()))
    }
}

fn validate_view_name(name: &str) -> Result<(), String> {
    if name.is_empty()
        || name.len() > 40
        || !name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        || !name.as_bytes()[0].is_ascii_lowercase()
    {
        return Err(format!(
            "view_name '{name}' must start with lowercase ASCII letter and contain only [a-z0-9_] (max 40 chars)"
        ));
    }
    Ok(())
}

/// Resolve and strictly validate a source table against required schema & PK.
fn validate_source_table(
    schema: &str,
    table: &str,
    expected_cols: &[(&str, &str)],
    expected_pk_col: &str,
) -> Result<u32, String> {
    let (relid, relkind, relpersistence): (u32, String, String) = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT c.oid::oid, c.relkind::text, c.relpersistence::text
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relname = $2",
            Some(1),
            &[
                DatumWithOid::from(schema),
                DatumWithOid::from(table),
            ],
        )?;
        let Some(row) = rows.next() else {
            return Ok(None);
        };
        let oid: pg_sys::Oid = row.get(1)?.unwrap();
        let kind: String = row.get(2)?.unwrap();
        let persist: String = row.get(3)?.unwrap();
        Ok::<_, spi::Error>(Some((oid.to_u32(), kind, persist)))
    })
    .map_err(|e| format!("failed to inspect source table {schema}.{table}: {e}"))?
    .ok_or_else(|| format!("source table {schema}.{table} does not exist"))?;

    if relkind != "r" {
        return Err(format!(
            "source table {schema}.{table} has unsupported relkind '{relkind}' (only regular heap tables 'r' are supported)"
        ));
    }
    if relpersistence != "p" {
        return Err(format!(
            "source table {schema}.{table} has unsupported relpersistence '{relpersistence}' (UNLOGGED/TEMPORARY tables are rejected)"
        ));
    }

    // Validate required columns and types.
    let actual_cols: Vec<(String, String)> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT a.attname::text, pg_catalog.format_type(a.atttypid, -1)::text
             FROM pg_catalog.pg_attribute a
             WHERE a.attrelid = $1::oid AND a.attnum > 0 AND NOT a.attisdropped
             ORDER BY a.attnum",
            None,
            &[DatumWithOid::from(pg_sys::Oid::from(relid))],
        )?;
        let mut out = Vec::new();
        for row in rows {
            let name: String = row.get(1)?.unwrap();
            let ty: String = row.get(2)?.unwrap();
            out.push((name, ty));
        }
        Ok::<_, spi::Error>(out)
    })
    .map_err(|e| format!("failed to inspect columns of {schema}.{table}: {e}"))?;

    for &(col_name, expected_type) in expected_cols {
        let found = actual_cols.iter().find(|(n, _)| n == col_name);
        match found {
            Some((_, actual_type)) if actual_type == expected_type => {}
            Some((_, actual_type)) => {
                return Err(format!(
                    "source table {schema}.{table} column '{col_name}' has type '{actual_type}', expected '{expected_type}'"
                ));
            }
            None => {
                return Err(format!(
                    "source table {schema}.{table} is missing required column '{col_name}' ({expected_type})"
                ));
            }
        }
    }

    // Validate single-column primary key on `expected_pk_col`.
    let pk_cols: Vec<String> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT a.attname::text
             FROM pg_catalog.pg_index i
             JOIN pg_catalog.pg_attribute a
               ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
             WHERE i.indrelid = $1::oid AND i.indisprimary
             ORDER BY array_position(i.indkey, a.attnum)",
            None,
            &[DatumWithOid::from(pg_sys::Oid::from(relid))],
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.get::<String>(1)?.unwrap());
        }
        Ok::<_, spi::Error>(out)
    })
    .map_err(|e| format!("failed to inspect primary key of {schema}.{table}: {e}"))?;

    if pk_cols != [expected_pk_col] {
        return Err(format!(
            "source table {schema}.{table} must have primary key ({expected_pk_col}), found {pk_cols:?}"
        ));
    }

    Ok(relid)
}

/// Create a Phase 1 hardcoded MVP incremental materialized view.
///
/// IMPORTANT: Does NOT create the logical replication slot synchronously
/// inside the caller's XID-bearing transaction (which would self-deadlock
/// PostgreSQL's SnapBuild). Instead, registers metadata in `dogpaddle.views`
/// and wakes the Supervisor BGW to launch a View BGW asynchronously.
pub fn create_mvp_view(
    view_name: &str,
    customers_table_raw: &str,
    orders_table_raw: &str,
    target_table_raw: &str,
) -> Result<i64, String> {
    validate_view_name(view_name)?;
    let (cust_schema, cust_table) = parse_qualified_name(customers_table_raw)?;
    let (ord_schema, ord_table) = parse_qualified_name(orders_table_raw)?;
    let (tgt_schema, tgt_table) = parse_qualified_name(target_table_raw)?;

    let customers_relid = validate_source_table(
        &cust_schema,
        &cust_table,
        &[("id", "bigint"), ("name", "text"), ("tier", "text")],
        "id",
    )?;
    let orders_relid = validate_source_table(
        &ord_schema,
        &ord_table,
        &[
            ("id", "bigint"),
            ("customer_id", "bigint"),
            ("status", "text"),
            ("amount", "numeric"),
        ],
        "id",
    )?;

    let slot_name = format!("dogpaddle_slot_{view_name}");
    let pub_name = format!("dogpaddle_pub_{view_name}");

    let def = MvpViewDef {
        kind: "mvp_customers_orders_v1".to_string(),
        customers_schema: cust_schema.clone(),
        customers_table: cust_table.clone(),
        customers_relid,
        orders_schema: ord_schema.clone(),
        orders_table: ord_table.clone(),
        orders_relid,
    };
    let def_json =
        serde_json::to_string(&def).map_err(|e| format!("failed to serialize view def: {e}"))?;

    let target_q = quote_qualified(&tgt_schema, &tgt_table);
    let cust_q = quote_qualified(&cust_schema, &cust_table);
    let ord_q = quote_qualified(&ord_schema, &ord_table);
    let pub_q = quote_ident(&pub_name);

    let view_id: i64 = Spi::connect_mut(|client| {
        client.update(
            &format!(
                "CREATE TABLE {target_q} (
                    customer_id           BIGINT NOT NULL,
                    customer_name         TEXT,
                    customer_tier         TEXT,
                    order_count           BIGINT NOT NULL,
                    non_null_amount_count BIGINT NOT NULL,
                    total_amount          NUMERIC
                )"
            ),
            None,
            &[],
        )?;
        client.update(
            &format!("CREATE INDEX ON {target_q} (customer_id)"),
            None,
            &[],
        )?;
        client.update(
            &format!("CREATE PUBLICATION {pub_q} FOR TABLE {cust_q}, {ord_q}"),
            None,
            &[],
        )?;

        let mut rows = client.update(
            "INSERT INTO dogpaddle.views (
                view_name, target_schema, target_table, slot_name, publication_name,
                definition_json, status
             )
             VALUES ($1, $2, $3, $4, $5, $6::jsonb, 'initializing')
             RETURNING view_id",
            Some(1),
            &[
                DatumWithOid::from(view_name),
                DatumWithOid::from(tgt_schema.as_str()),
                DatumWithOid::from(tgt_table.as_str()),
                DatumWithOid::from(slot_name.as_str()),
                DatumWithOid::from(pub_name.as_str()),
                DatumWithOid::from(def_json.as_str()),
            ],
        )?;
        let id = rows
            .next()
            .and_then(|r| r.get::<i64>(1).ok().flatten())
            .expect("INSERT ... RETURNING view_id must return a row");
        Ok::<_, spi::Error>(id)
    })
    .map_err(|e| format!("failed to create MVP view '{view_name}': {e}"))?;

    Ok(view_id)
}

/// Mark a view as `'dropping'` so the Supervisor BGW terminates its worker and
/// cleans up its replication slot, publication, target table, and catalog row.
pub fn request_drop_view(view_name: &str) -> Result<bool, String> {
    let updated: bool = Spi::connect_mut(|client| {
        let rows = client.update(
            "UPDATE dogpaddle.views
             SET status = 'dropping', updated_at = now()
             WHERE view_name = $1",
            None,
            &[DatumWithOid::from(view_name)],
        )?;
        Ok::<_, spi::Error>(!rows.is_empty())
    })
    .map_err(|e| format!("failed to request drop for view '{view_name}': {e}"))?;
    Ok(updated)
}

/// Check whether `dogpaddle.views` catalog table exists in the current database.
pub fn catalog_exists() -> Result<bool, spi::Error> {
    Ok(Spi::get_one::<bool>("SELECT to_regclass('dogpaddle.views') IS NOT NULL")?.unwrap_or(false))
}

/// List all views for Supervisor BGW reconciliation.
pub fn list_schedule_entries() -> Result<Vec<ViewScheduleEntry>, spi::Error> {
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT view_id, view_name, status, slot_name, publication_name,
                    target_schema, target_table
             FROM dogpaddle.views
             ORDER BY view_id",
            None,
            &[],
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(ViewScheduleEntry {
                view_id: row.get(1)?.unwrap(),
                view_name: row.get(2)?.unwrap(),
                status: row.get(3)?.unwrap(),
                slot_name: row.get(4)?.unwrap(),
                publication_name: row.get(5)?.unwrap(),
                target_schema: row.get(6)?.unwrap(),
                target_table: row.get(7)?.unwrap(),
            });
        }
        Ok(out)
    })
}

/// Load a single view record by `view_id`.
pub fn load_view_record(view_id: i64) -> Result<Option<ViewRecord>, String> {
    let raw = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT view_id, view_name, target_schema, target_table, slot_name,
                    publication_name, definition_json::text, status, applied_lsn::text
             FROM dogpaddle.views
             WHERE view_id = $1",
            Some(1),
            &[DatumWithOid::from(view_id)],
        )?;
        let Some(row) = rows.next() else {
            return Ok(None);
        };
        Ok::<_, spi::Error>(Some((
            row.get::<i64>(1)?.unwrap(),
            row.get::<String>(2)?.unwrap(),
            row.get::<String>(3)?.unwrap(),
            row.get::<String>(4)?.unwrap(),
            row.get::<String>(5)?.unwrap(),
            row.get::<String>(6)?.unwrap(),
            row.get::<String>(7)?.unwrap(),
            row.get::<String>(8)?.unwrap(),
            row.get::<String>(9)?,
        )))
    })
    .map_err(|e| format!("failed to load view {view_id}: {e}"))?;

    let Some((
        view_id,
        view_name,
        target_schema,
        target_table,
        slot_name,
        publication_name,
        def_str,
        status,
        applied_lsn,
    )) = raw
    else {
        return Ok(None);
    };

    let def: MvpViewDef = serde_json::from_str(&def_str)
        .map_err(|e| format!("invalid definition_json for view {view_id}: {e}"))?;

    Ok(Some(ViewRecord {
        view_id,
        view_name,
        target_schema,
        target_table,
        slot_name,
        publication_name,
        def,
        status,
        applied_lsn,
    }))
}

/// Update `status` and optional `last_error` in `dogpaddle.views`.
pub fn set_view_status(
    view_id: i64,
    status: &str,
    last_error: Option<&str>,
) -> Result<(), spi::Error> {
    Spi::connect_mut(|client| {
        client.update(
            "UPDATE dogpaddle.views
             SET status = $1, last_error = $2, updated_at = now()
             WHERE view_id = $3",
            None,
            &[
                DatumWithOid::from(status),
                DatumWithOid::from(last_error),
                DatumWithOid::from(view_id),
            ],
        )?;
        Ok(())
    })
}

/// Finalize dropping a view's SQL objects (publication, target table, catalog row)
/// after its worker has exited and its replication slot has been dropped.
pub fn finalize_drop_view_sql(entry: &ViewScheduleEntry) -> Result<(), spi::Error> {
    let pub_q = quote_ident(&entry.publication_name);
    let target_q = quote_qualified(&entry.target_schema, &entry.target_table);
    Spi::connect_mut(|client| {
        client.update(&format!("DROP PUBLICATION IF EXISTS {pub_q}"), None, &[])?;
        client.update(&format!("DROP TABLE IF EXISTS {target_q}"), None, &[])?;
        client.update(
            "DELETE FROM dogpaddle.views WHERE view_id = $1",
            None,
            &[DatumWithOid::from(entry.view_id)],
        )?;
        Ok(())
    })
}
