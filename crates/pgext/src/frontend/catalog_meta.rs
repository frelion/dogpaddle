//! Safe SPI metadata lookups for source-table validation and column loading.

use dogpaddle_core::plan::ColumnSpec;
use dogpaddle_core::types::PgType;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

pub(crate) struct RelationMeta {
    pub schema: String,
    pub table: String,
    pub relkind: String,
    pub relpersistence: String,
    pub relreplident: String,
    pub has_inh_children: bool,
    pub pk_attnums: Vec<i16>,
    pub pk_is_deferrable: bool,
    pub streaming_view_status: Option<String>,
}

pub(super) fn pg_oid_to_type(oid: u32) -> Result<PgType, String> {
    PgType::from_pg_oid(oid).ok_or_else(|| {
        let name = format_type_name(oid);
        format!("unsupported PostgreSQL data type '{name}' (oid={oid})")
    })
}

pub(crate) fn load_relation_meta(relid: u32) -> Result<RelationMeta, String> {
    let oid = pg_sys::Oid::from(relid);
    let (schema, table, relkind, relpersistence, relreplident, has_inh_children): (
        String,
        String,
        String,
        String,
        String,
        bool,
    ) = Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT n.nspname::text, c.relname::text, c.relkind::text,
                    c.relpersistence::text, c.relreplident::text,
                    EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhparent = c.oid)
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE c.oid = $1::oid",
            Some(1),
            &[DatumWithOid::from(oid)],
        )?;
        let Some(row) = rows.next() else {
            return Ok(None);
        };
        Ok::<_, spi::Error>(Some((
            row.get(1)?.unwrap(),
            row.get(2)?.unwrap(),
            row.get(3)?.unwrap(),
            row.get(4)?.unwrap(),
            row.get(5)?.unwrap(),
            row.get::<bool>(6)?.unwrap_or(false),
        )))
    })
    .map_err(|e| format!("failed to inspect source relation oid={relid}: {e}"))?
    .ok_or_else(|| format!("source relation oid={relid} does not exist"))?;

    let (pk_attnums, pk_is_deferrable): (Vec<i16>, bool) = Spi::connect(|client| {
        let rows = client.select(
            "SELECT a.attnum::int2, COALESCE(con.condeferrable, false)
             FROM pg_catalog.pg_index i
             LEFT JOIN pg_catalog.pg_constraint con
               ON con.conrelid = i.indrelid
              AND con.conindid = i.indexrelid
              AND con.contype = 'p'
             JOIN pg_catalog.pg_attribute a
               ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
             WHERE i.indrelid = $1::oid AND i.indisprimary
             ORDER BY array_position(i.indkey, a.attnum)",
            None,
            &[DatumWithOid::from(oid)],
        )?;
        let mut attnums = Vec::new();
        let mut deferrable = false;
        for row in rows {
            attnums.push(row.get::<i16>(1)?.unwrap());
            deferrable |= row.get::<bool>(2)?.unwrap_or(false);
        }
        Ok::<_, spi::Error>((attnums, deferrable))
    })
    .map_err(|e| format!("failed to inspect primary key of {schema}.{table}: {e}"))?;

    let streaming_view_status: Option<String> = Spi::connect(|client| {
        let has_catalog = client
            .select(
                "SELECT to_regclass('dogpaddle.views') IS NOT NULL",
                Some(1),
                &[],
            )?
            .next()
            .and_then(|r| r.get::<bool>(1).ok().flatten())
            .unwrap_or(false);
        if !has_catalog {
            return Ok(None);
        }
        let mut rows = client.select(
            "SELECT status::text
             FROM dogpaddle.views
             WHERE target_schema = $1 AND target_table = $2",
            Some(1),
            &[
                DatumWithOid::from(schema.as_str()),
                DatumWithOid::from(table.as_str()),
            ],
        )?;
        Ok::<_, spi::Error>(rows.next().and_then(|r| r.get::<String>(1).ok().flatten()))
    })
    .map_err(|e| format!("failed to inspect streaming table status of {schema}.{table}: {e}"))?;

    Ok(RelationMeta {
        schema,
        table,
        relkind,
        relpersistence,
        relreplident,
        has_inh_children,
        pk_attnums,
        pk_is_deferrable,
        streaming_view_status,
    })
}

pub(crate) struct RawTableCol {
    pub attnum: i16,
    pub name: String,
    pub typoid: u32,
    pub not_null: bool,
    pub deterministic_collation: bool,
}

pub(crate) fn load_raw_table_columns(relid: u32) -> Result<Vec<RawTableCol>, String> {
    let oid = pg_sys::Oid::from(relid);
    Spi::connect(|client| {
        let rows = client.select(
            "SELECT a.attnum::int2, a.attname::text, a.atttypid::oid, a.attnotnull,
                    COALESCE(co.collisdeterministic, true)
             FROM pg_catalog.pg_attribute a
             LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation
             WHERE a.attrelid = $1::oid AND a.attnum > 0 AND NOT a.attisdropped
             ORDER BY a.attnum",
            None,
            &[DatumWithOid::from(oid)],
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push(RawTableCol {
                attnum: row.get::<i16>(1)?.unwrap(),
                name: row.get::<String>(2)?.unwrap(),
                typoid: row.get::<pg_sys::Oid>(3)?.unwrap().to_u32(),
                not_null: row.get::<bool>(4)?.unwrap_or(false),
                deterministic_collation: row.get::<bool>(5)?.unwrap_or(true),
            });
        }
        Ok::<_, spi::Error>(out)
    })
    .map_err(|e| format!("failed to query columns for oid={relid}: {e}"))
}

pub(super) fn load_table_columns(
    relid: u32,
    attnum_filter: Option<&[i16]>,
) -> Result<Vec<(i16, ColumnSpec, bool)>, String> {
    let raw_cols = load_raw_table_columns(relid)?;
    let mut out = Vec::new();
    for col in raw_cols {
        if let Some(wanted) = attnum_filter
            && !wanted.contains(&col.attnum)
        {
            continue;
        }
        if !col.deterministic_collation {
            return Err(format!(
                "column '{}' on relid {relid} uses a nondeterministic collation, which is not supported in streaming tables",
                col.name
            ));
        }
        let pg_type = pg_oid_to_type(col.typoid)
            .map_err(|e| format!("column '{}' on relid {relid}: {e}", col.name))?;
        out.push((col.attnum, ColumnSpec { name: col.name, pg_type }, col.not_null));
    }
    Ok(out)
}

fn format_type_name(oid: u32) -> String {
    Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT pg_catalog.format_type($1::oid, -1)::text",
            Some(1),
            &[DatumWithOid::from(pg_sys::Oid::from(oid))],
        )?;
        Ok::<_, spi::Error>(
            rows.next()
                .and_then(|r| r.get::<String>(1).ok().flatten())
                .unwrap_or_else(|| format!("oid({oid})")),
        )
    })
    .unwrap_or_else(|_| format!("oid({oid})"))
}
