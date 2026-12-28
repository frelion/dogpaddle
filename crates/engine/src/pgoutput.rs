//! PostgreSQL `pgoutput` logical replication protocol (v1) binary decoder.
//!
//! Pure Rust, zero `unsafe`, fail-closed on truncated or malformed messages.

use thiserror::Error;

/// Error returned when decoding a `pgoutput` binary payload.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum PgOutputError {
    #[error("unexpected end of pgoutput message while reading {0}")]
    Truncated(&'static str),
    #[error("unterminated C-string in pgoutput message ({0})")]
    UnterminatedString(&'static str),
    #[error("invalid UTF-8 in pgoutput field ({0}): {1}")]
    InvalidUtf8(&'static str, String),
    #[error("unexpected tuple tag 0x{0:02x} in {1}")]
    UnexpectedTag(u8, &'static str),
    #[error("unsupported pgoutput message tag 0x{0:02x}")]
    UnsupportedMessageTag(u8),
    #[error("trailing {0} unconsumed bytes in pgoutput message")]
    TrailingBytes(usize),
}

/// A column definition inside a `Relation` (`'R'`) message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationColumn {
    /// Bit 0 (`0x01`) is set if the column is part of the replica identity key.
    pub flags: u8,
    pub name: String,
    pub type_oid: u32,
    pub type_mod: i32,
}

impl RelationColumn {
    pub fn is_key(&self) -> bool {
        (self.flags & 0x01) != 0
    }
}

/// Relation metadata message (`'R'`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelationMsg {
    pub rel_id: u32,
    pub namespace: String,
    pub name: String,
    /// `'d'` default, `'n'` nothing, `'f'` full, `'i'` index.
    pub replica_identity: u8,
    pub columns: Vec<RelationColumn>,
}

/// Single column payload inside a `pgoutput` `TupleData`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TupleField {
    /// `'n'`: SQL `NULL`.
    Null,
    /// `'u'`: Unchanged TOASTed value (not sent on wire; preserve prior value).
    UnchangedToast,
    /// `'t'`: PostgreSQL canonical text representation.
    Text(String),
    /// `'b'`: Binary representation (only when `binary=true`, rejected in v1).
    Binary(Vec<u8>),
}

/// Whether the old tuple in `UPDATE`/`DELETE` is a key (`'K'`) or full row (`'O'`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OldTupleKind {
    Key,
    Full,
}

/// Decoded `pgoutput` v1 message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgOutputMessage {
    Begin {
        final_lsn: u64,
        commit_ts_pg_us: i64,
        xid: u32,
    },
    Commit {
        flags: u8,
        commit_lsn: u64,
        end_lsn: u64,
        commit_ts_pg_us: i64,
    },
    Origin {
        origin_lsn: u64,
        name: String,
    },
    Relation(RelationMsg),
    Type {
        type_oid: u32,
        namespace: String,
        name: String,
    },
    Insert {
        rel_id: u32,
        new_tuple: Vec<TupleField>,
    },
    Update {
        rel_id: u32,
        old_tuple: Option<(OldTupleKind, Vec<TupleField>)>,
        new_tuple: Vec<TupleField>,
    },
    Delete {
        rel_id: u32,
        old_kind: OldTupleKind,
        old_tuple: Vec<TupleField>,
    },
    Truncate {
        options: u8,
        rel_ids: Vec<u32>,
    },
    /// Logical decoding message (`'M'`), ignored by MV circuits.
    Message {
        flags: u8,
        lsn: u64,
        prefix: String,
    },
}

/// Decode a single `pgoutput` v1 message from an XLogData payload slice.
pub fn decode_pgoutput(bytes: &[u8]) -> Result<PgOutputMessage, PgOutputError> {
    let mut r = Reader::new(bytes);
    let tag = r.read_u8("message tag")?;
    let msg = match tag {
        b'B' => {
            let final_lsn = r.read_u64("begin.final_lsn")?;
            let commit_ts_pg_us = r.read_i64("begin.commit_ts")?;
            let xid = r.read_u32("begin.xid")?;
            PgOutputMessage::Begin {
                final_lsn,
                commit_ts_pg_us,
                xid,
            }
        }
        b'C' => {
            let flags = r.read_u8("commit.flags")?;
            let commit_lsn = r.read_u64("commit.commit_lsn")?;
            let end_lsn = r.read_u64("commit.end_lsn")?;
            let commit_ts_pg_us = r.read_i64("commit.commit_ts")?;
            PgOutputMessage::Commit {
                flags,
                commit_lsn,
                end_lsn,
                commit_ts_pg_us,
            }
        }
        b'O' => {
            let origin_lsn = r.read_u64("origin.lsn")?;
            let name = r.read_cstring("origin.name")?;
            PgOutputMessage::Origin { origin_lsn, name }
        }
        b'R' => {
            let rel_id = r.read_u32("relation.rel_id")?;
            let namespace = r.read_cstring("relation.namespace")?;
            let name = r.read_cstring("relation.name")?;
            let replica_identity = r.read_u8("relation.replica_identity")?;
            let ncols = r.read_u16("relation.ncols")? as usize;
            let mut columns = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                let flags = r.read_u8("relation.col.flags")?;
                let col_name = r.read_cstring("relation.col.name")?;
                let type_oid = r.read_u32("relation.col.type_oid")?;
                let type_mod = r.read_i32("relation.col.type_mod")?;
                columns.push(RelationColumn {
                    flags,
                    name: col_name,
                    type_oid,
                    type_mod,
                });
            }
            PgOutputMessage::Relation(RelationMsg {
                rel_id,
                namespace,
                name,
                replica_identity,
                columns,
            })
        }
        b'Y' => {
            let type_oid = r.read_u32("type.oid")?;
            let namespace = r.read_cstring("type.namespace")?;
            let name = r.read_cstring("type.name")?;
            PgOutputMessage::Type {
                type_oid,
                namespace,
                name,
            }
        }
        b'I' => {
            let rel_id = r.read_u32("insert.rel_id")?;
            let tuple_tag = r.read_u8("insert.tuple_tag")?;
            if tuple_tag != b'N' {
                return Err(PgOutputError::UnexpectedTag(tuple_tag, "insert"));
            }
            let new_tuple = r.read_tuple_data()?;
            PgOutputMessage::Insert { rel_id, new_tuple }
        }
        b'U' => {
            let rel_id = r.read_u32("update.rel_id")?;
            let next_tag = r.read_u8("update.tuple_tag")?;
            let (old_tuple, new_tuple) = match next_tag {
                b'K' => {
                    let old = r.read_tuple_data()?;
                    let new_tag = r.read_u8("update.new_tag")?;
                    if new_tag != b'N' {
                        return Err(PgOutputError::UnexpectedTag(new_tag, "update.new"));
                    }
                    let new = r.read_tuple_data()?;
                    (Some((OldTupleKind::Key, old)), new)
                }
                b'O' => {
                    let old = r.read_tuple_data()?;
                    let new_tag = r.read_u8("update.new_tag")?;
                    if new_tag != b'N' {
                        return Err(PgOutputError::UnexpectedTag(new_tag, "update.new"));
                    }
                    let new = r.read_tuple_data()?;
                    (Some((OldTupleKind::Full, old)), new)
                }
                b'N' => {
                    let new = r.read_tuple_data()?;
                    (None, new)
                }
                other => return Err(PgOutputError::UnexpectedTag(other, "update")),
            };
            PgOutputMessage::Update {
                rel_id,
                old_tuple,
                new_tuple,
            }
        }
        b'D' => {
            let rel_id = r.read_u32("delete.rel_id")?;
            let kind_tag = r.read_u8("delete.kind_tag")?;
            let old_kind = match kind_tag {
                b'K' => OldTupleKind::Key,
                b'O' => OldTupleKind::Full,
                other => return Err(PgOutputError::UnexpectedTag(other, "delete")),
            };
            let old_tuple = r.read_tuple_data()?;
            PgOutputMessage::Delete {
                rel_id,
                old_kind,
                old_tuple,
            }
        }
        b'T' => {
            let nrels = r.read_u32("truncate.nrels")? as usize;
            let options = r.read_u8("truncate.options")?;
            let mut rel_ids = Vec::with_capacity(nrels);
            for _ in 0..nrels {
                rel_ids.push(r.read_u32("truncate.rel_id")?);
            }
            PgOutputMessage::Truncate { options, rel_ids }
        }
        b'M' => {
            let flags = r.read_u8("message.flags")?;
            let lsn = r.read_u64("message.lsn")?;
            let prefix = r.read_cstring("message.prefix")?;
            let content_len = r.read_u32("message.content_len")? as usize;
            let _ = r.read_bytes(content_len, "message.content")?;
            PgOutputMessage::Message { flags, lsn, prefix }
        }
        other => return Err(PgOutputError::UnsupportedMessageTag(other)),
    };

    if r.remaining() != 0 {
        return Err(PgOutputError::TrailingBytes(r.remaining()));
    }
    Ok(msg)
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_bytes(&mut self, len: usize, label: &'static str) -> Result<&'a [u8], PgOutputError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or(PgOutputError::Truncated(label))?;
        if end > self.buf.len() {
            return Err(PgOutputError::Truncated(label));
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u8(&mut self, label: &'static str) -> Result<u8, PgOutputError> {
        Ok(self.read_bytes(1, label)?[0])
    }

    fn read_u16(&mut self, label: &'static str) -> Result<u16, PgOutputError> {
        let b = self.read_bytes(2, label)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn read_u32(&mut self, label: &'static str) -> Result<u32, PgOutputError> {
        let b = self.read_bytes(4, label)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_i32(&mut self, label: &'static str) -> Result<i32, PgOutputError> {
        let b = self.read_bytes(4, label)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn read_u64(&mut self, label: &'static str) -> Result<u64, PgOutputError> {
        let b = self.read_bytes(8, label)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_i64(&mut self, label: &'static str) -> Result<i64, PgOutputError> {
        let b = self.read_bytes(8, label)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn read_cstring(&mut self, label: &'static str) -> Result<String, PgOutputError> {
        let rest = &self.buf[self.pos..];
        let nul_rel = rest
            .iter()
            .position(|&b| b == 0)
            .ok_or(PgOutputError::UnterminatedString(label))?;
        let slice = &rest[..nul_rel];
        self.pos += nul_rel + 1;
        std::str::from_utf8(slice)
            .map(str::to_string)
            .map_err(|e| PgOutputError::InvalidUtf8(label, e.to_string()))
    }

    fn read_tuple_data(&mut self) -> Result<Vec<TupleField>, PgOutputError> {
        let ncols = self.read_u16("tuple.ncols")? as usize;
        let mut fields = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let kind = self.read_u8("tuple.col_kind")?;
            match kind {
                b'n' => fields.push(TupleField::Null),
                b'u' => fields.push(TupleField::UnchangedToast),
                b't' => {
                    let len = self.read_u32("tuple.text.len")? as usize;
                    let raw = self.read_bytes(len, "tuple.text.bytes")?;
                    let s = std::str::from_utf8(raw)
                        .map_err(|e| PgOutputError::InvalidUtf8("tuple.text", e.to_string()))?;
                    fields.push(TupleField::Text(s.to_string()));
                }
                b'b' => {
                    let len = self.read_u32("tuple.bin.len")? as usize;
                    let raw = self.read_bytes(len, "tuple.bin.bytes")?;
                    fields.push(TupleField::Binary(raw.to_vec()));
                }
                other => return Err(PgOutputError::UnexpectedTag(other, "tuple.col_kind")),
            }
        }
        Ok(fields)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_begin_commit_and_truncate() {
        let mut begin = vec![b'B'];
        begin.extend_from_slice(&0x0000_0001_0002_0003u64.to_be_bytes());
        begin.extend_from_slice(&123_456i64.to_be_bytes());
        begin.extend_from_slice(&42u32.to_be_bytes());
        assert_eq!(
            decode_pgoutput(&begin).unwrap(),
            PgOutputMessage::Begin {
                final_lsn: 0x0000_0001_0002_0003,
                commit_ts_pg_us: 123_456,
                xid: 42,
            }
        );

        let mut commit = vec![b'C', 0u8];
        commit.extend_from_slice(&100u64.to_be_bytes());
        commit.extend_from_slice(&120u64.to_be_bytes());
        commit.extend_from_slice(&999i64.to_be_bytes());
        assert_eq!(
            decode_pgoutput(&commit).unwrap(),
            PgOutputMessage::Commit {
                flags: 0,
                commit_lsn: 100,
                end_lsn: 120,
                commit_ts_pg_us: 999,
            }
        );

        let mut trunc = vec![b'T'];
        trunc.extend_from_slice(&2u32.to_be_bytes());
        trunc.push(0x01);
        trunc.extend_from_slice(&16384u32.to_be_bytes());
        trunc.extend_from_slice(&16385u32.to_be_bytes());
        assert_eq!(
            decode_pgoutput(&trunc).unwrap(),
            PgOutputMessage::Truncate {
                options: 1,
                rel_ids: vec![16384, 16385],
            }
        );
    }

    #[test]
    fn decode_relation_and_update_with_old_key_and_toast() {
        let mut rel = vec![b'R'];
        rel.extend_from_slice(&16384u32.to_be_bytes());
        rel.extend_from_slice(b"public\0customers\0");
        rel.push(b'd');
        rel.extend_from_slice(&2u16.to_be_bytes());
        // col 0: id (key)
        rel.push(1);
        rel.extend_from_slice(b"id\0");
        rel.extend_from_slice(&20u32.to_be_bytes());
        rel.extend_from_slice(&(-1i32).to_be_bytes());
        // col 1: name
        rel.push(0);
        rel.extend_from_slice(b"name\0");
        rel.extend_from_slice(&25u32.to_be_bytes());
        rel.extend_from_slice(&(-1i32).to_be_bytes());

        let msg = decode_pgoutput(&rel).unwrap();
        match msg {
            PgOutputMessage::Relation(r) => {
                assert_eq!(r.rel_id, 16384);
                assert_eq!(r.namespace, "public");
                assert_eq!(r.name, "customers");
                assert_eq!(r.replica_identity, b'd');
                assert_eq!(r.columns.len(), 2);
                assert!(r.columns[0].is_key());
                assert!(!r.columns[1].is_key());
            }
            other => panic!("unexpected: {other:?}"),
        }

        // UPDATE with 'K' old key (id=1, name=NULL) and 'N' new tuple (id=2, name='u' toast)
        let mut upd = vec![b'U'];
        upd.extend_from_slice(&16384u32.to_be_bytes());
        upd.push(b'K');
        upd.extend_from_slice(&2u16.to_be_bytes());
        upd.push(b't');
        upd.extend_from_slice(&1u32.to_be_bytes());
        upd.push(b'1');
        upd.push(b'n');
        upd.push(b'N');
        upd.extend_from_slice(&2u16.to_be_bytes());
        upd.push(b't');
        upd.extend_from_slice(&1u32.to_be_bytes());
        upd.push(b'2');
        upd.push(b'u');

        assert_eq!(
            decode_pgoutput(&upd).unwrap(),
            PgOutputMessage::Update {
                rel_id: 16384,
                old_tuple: Some((
                    OldTupleKind::Key,
                    vec![TupleField::Text("1".to_string()), TupleField::Null]
                )),
                new_tuple: vec![
                    TupleField::Text("2".to_string()),
                    TupleField::UnchangedToast
                ],
            }
        );
    }
}
