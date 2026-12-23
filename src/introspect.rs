//! Schemas, tables and columns from SQL Server's catalog views (`sys.*`) of the database the
//! connection is in. Lists are grouped here rather than with `STRING_AGG`, which SQL Server
//! only has from 2017.

use std::collections::HashMap;

use spelaion_driver_api::{
    ColumnInfo, ConstraintInfo, ConstraintKind, DriverError, ForeignKeyInfo, IndexInfo, LikeFilter,
    ObjectInfo, ObjectKind, ReferencingKey, Result, SchemaColumn, SchemaInfo, TableInfo,
};

use crate::SqlServerConnection;

fn text(row: &[Option<String>], i: usize) -> String {
    row.get(i).cloned().flatten().unwrap_or_default()
}

fn flag(row: &[Option<String>], i: usize) -> bool {
    row.get(i).cloned().flatten().is_some_and(|v| v == "1")
}

/// `like` as SQL over `column`, its patterns appended to `params` as `@Pn` (ADR-025).
pub(crate) fn like_sql(like: &LikeFilter, column: &str, params: &mut Vec<String>) -> String {
    like.sql(column, |pattern| {
        params.push(pattern.to_string());
        format!("@P{}", params.len())
    })
}

pub async fn list_schemas(
    conn: &SqlServerConnection,
    like: &LikeFilter,
) -> Result<Vec<SchemaInfo>> {
    let mut params = Vec::new();
    let narrow = like_sql(like, "name", &mut params);
    // The `db_*` role schemas (16384…) and `guest` hold nothing of the user's.
    let rows = conn
        .rows(
            &format!(
                "select name, case when name in ('sys', 'INFORMATION_SCHEMA', 'guest') \
                         or schema_id >= 16384 then 1 else 0 end \
                 from sys.schemas where 1 = 1{narrow} order by 2, name"
            ),
            params,
        )
        .await?;
    Ok(rows
        .iter()
        .map(|row| SchemaInfo {
            name: text(row, 0),
            system: flag(row, 1),
        })
        .collect())
}

async fn objects(
    conn: &SqlServerConnection,
    schema: &str,
    name: Option<&str>,
    like: &LikeFilter,
) -> Result<Vec<ObjectInfo>> {
    let mut params = vec![schema.to_string(), name.unwrap_or("").to_string()];
    let narrow = like_sql(like, "o.name", &mut params);
    let rows = conn
        .rows(
            &format!(
                "select o.name, case o.type when 'V' then 1 else 0 end, \
                    (select sum(p.rows) from sys.partitions p \
                      where p.object_id = o.object_id and p.index_id in (0, 1)), \
                    cast(ep.value as nvarchar(4000)) \
             from sys.objects o \
             join sys.schemas s on s.schema_id = o.schema_id \
             left join sys.extended_properties ep \
               on ep.class = 1 and ep.major_id = o.object_id and ep.minor_id = 0 \
              and ep.name = 'MS_Description' \
             where s.name = @P1 and o.type in ('U', 'V') and o.is_ms_shipped = 0 \
               and (@P2 = '' or o.name = @P2){narrow} \
             order by o.name"
            ),
            params,
        )
        .await?;
    Ok(rows
        .iter()
        .map(|row| ObjectInfo {
            schema: schema.to_string(),
            name: text(row, 0),
            kind: if flag(row, 1) {
                ObjectKind::View
            } else {
                ObjectKind::Table
            },
            estimated_rows: row.get(2).cloned().flatten().and_then(|n| n.parse().ok()),
            comment: row.get(3).cloned().flatten().filter(|c| !c.is_empty()),
        })
        .collect())
}

pub async fn list_objects(
    conn: &SqlServerConnection,
    schema: &str,
    like: &LikeFilter,
) -> Result<Vec<ObjectInfo>> {
    objects(conn, schema, None, like).await
}

/// The type as written in `CREATE TABLE`: `nvarchar(80)`, `varchar(max)`, `decimal(12,2)`.
pub(crate) fn native_type(name: &str, max_length: i64, precision: i64, scale: i64) -> String {
    match name {
        "varchar" | "char" | "varbinary" | "binary" => {
            if max_length < 0 {
                format!("{name}(max)")
            } else {
                format!("{name}({max_length})")
            }
        }
        // Lengths of the national types count bytes: two per character.
        "nvarchar" | "nchar" => {
            if max_length < 0 {
                format!("{name}(max)")
            } else {
                format!("{name}({})", max_length / 2)
            }
        }
        "decimal" | "numeric" => format!("{name}({precision},{scale})"),
        "datetime2" | "time" | "datetimeoffset" => format!("{name}({scale})"),
        _ => name.to_string(),
    }
}

/// Every column of the schema's tables and views (those `list_objects` lists).
pub async fn list_columns(conn: &SqlServerConnection, schema: &str) -> Result<Vec<SchemaColumn>> {
    let rows = conn
        .rows(
            "select o.name, c.name, t.name, c.max_length, c.precision, c.scale              from sys.columns c              join sys.objects o on o.object_id = c.object_id              join sys.schemas s on s.schema_id = o.schema_id              join sys.types t on t.user_type_id = c.user_type_id              where s.name = @P1 and o.type in ('U', 'V') and o.is_ms_shipped = 0              order by o.name, c.column_id",
            vec![schema.to_string()],
        )
        .await?;
    let number = |row: &[Option<String>], i| text(row, i).parse::<i64>().unwrap_or(0);
    Ok(rows
        .iter()
        .map(|row| SchemaColumn {
            table: text(row, 0),
            name: text(row, 1),
            native_type: native_type(
                &text(row, 2),
                number(row, 3),
                number(row, 4),
                number(row, 5),
            ),
        })
        .collect())
}

pub async fn describe_table(
    conn: &SqlServerConnection,
    schema: &str,
    name: &str,
) -> Result<TableInfo> {
    describe(conn, schema, Some(name))
        .await?
        .pop()
        .ok_or_else(|| DriverError::Other(format!("{schema}.{name} does not exist")))
}

/// Every table of `schema`, views left out, ordered by name, in as many catalog queries as one
/// table takes (SpelaionDB's SDB-220): the same queries without the table's name, so each is
/// exactly what [`describe_table`] says of it.
pub async fn describe_tables(conn: &SqlServerConnection, schema: &str) -> Result<Vec<TableInfo>> {
    describe(conn, schema, None).await
}

type Row = Vec<Option<String>>;

/// The rows of a query whose first column is the table's name, by table. Their order is kept.
fn by_table(rows: Vec<Row>) -> HashMap<String, Vec<Row>> {
    let mut tables: HashMap<String, Vec<Row>> = HashMap::new();
    for mut row in rows {
        let table = text(&row, 0);
        row.drain(..1);
        tables.entry(table).or_default().push(row);
    }
    tables
}

/// One table or view (`name`), or every table of the schema.
async fn describe(
    conn: &SqlServerConnection,
    schema: &str,
    name: Option<&str>,
) -> Result<Vec<TableInfo>> {
    let mut objects = objects(conn, schema, name, &LikeFilter::default()).await?;
    if name.is_none() {
        objects.retain(|object| object.kind == ObjectKind::Table);
    }
    if objects.is_empty() {
        return Ok(Vec::new());
    }
    // The tables and views the queries are about, as `o`: the schema's, or only the one named.
    let mut params = vec![schema.to_string()];
    params.extend(name.map(str::to_string));
    let relations = format!(
        "s.name = @P1 and o.type in ('U', 'V') and o.is_ms_shipped = 0{}",
        if name.is_some() {
            " and o.name = @P2"
        } else {
            ""
        }
    );

    let columns = conn
        .rows(
            &format!(
                "select o.name, c.name, t.name, c.max_length, c.precision, c.scale, \
                        c.is_nullable, dc.definition, cast(ep.value as nvarchar(4000)) \
                 from sys.columns c \
                 join sys.objects o on o.object_id = c.object_id \
                 join sys.schemas s on s.schema_id = o.schema_id \
                 join sys.types t on t.user_type_id = c.user_type_id \
                 left join sys.default_constraints dc on dc.object_id = c.default_object_id \
                 left join sys.extended_properties ep \
                   on ep.class = 1 and ep.major_id = c.object_id and ep.minor_id = c.column_id \
                  and ep.name = 'MS_Description' \
                 where {relations} \
                 order by o.name, c.column_id"
            ),
            params.clone(),
        )
        .await?;
    // One row per index column, in order.
    let indexes = conn
        .rows(
            &format!(
                "select o.name, i.name, i.is_unique, i.is_primary_key, i.type_desc, c.name, \
                        ic.is_descending_key \
                 from sys.indexes i \
                 join sys.objects o on o.object_id = i.object_id \
                 join sys.schemas s on s.schema_id = o.schema_id \
                 join sys.index_columns ic \
                   on ic.object_id = i.object_id and ic.index_id = i.index_id \
                 join sys.columns c on c.object_id = ic.object_id and c.column_id = ic.column_id \
                 where {relations} and i.name is not null and ic.is_included_column = 0 \
                 order by o.name, i.is_primary_key desc, i.name, ic.key_ordinal"
            ),
            params.clone(),
        )
        .await?;
    let foreign_keys = conn
        .rows(
            &format!(
                "select o.name, fk.name, pc.name, schema_name(rt.schema_id), rt.name, rc.name \
                 from sys.foreign_keys fk \
                 join sys.objects o on o.object_id = fk.parent_object_id \
                 join sys.schemas s on s.schema_id = o.schema_id \
                 join sys.foreign_key_columns fkc on fkc.constraint_object_id = fk.object_id \
                 join sys.columns pc \
                   on pc.object_id = fkc.parent_object_id and pc.column_id = fkc.parent_column_id \
                 join sys.tables rt on rt.object_id = fkc.referenced_object_id \
                 join sys.columns rc \
                   on rc.object_id = fkc.referenced_object_id \
                  and rc.column_id = fkc.referenced_column_id \
                 where {relations} \
                 order by o.name, fk.name, fkc.constraint_column_id"
            ),
            params.clone(),
        )
        .await?;
    // Primary key and unique constraints (one row per column, in order), then checks.
    let constraints = conn
        .rows(
            &format!(
                "select o.name, kc.name, kc.type, c.name, null, \
                        case kc.type when 'PK' then 0 else 1 end, ic.key_ordinal \
                 from sys.key_constraints kc \
                 join sys.objects o on o.object_id = kc.parent_object_id \
                 join sys.schemas s on s.schema_id = o.schema_id \
                 join sys.index_columns ic \
                   on ic.object_id = kc.parent_object_id and ic.index_id = kc.unique_index_id \
                 join sys.columns c on c.object_id = ic.object_id and c.column_id = ic.column_id \
                 where {relations} and ic.is_included_column = 0 \
                 union all \
                 select o.name, cc.name, 'C', null, cc.definition, 2, 0 \
                 from sys.check_constraints cc \
                 join sys.objects o on o.object_id = cc.parent_object_id \
                 join sys.schemas s on s.schema_id = o.schema_id \
                 where {relations} \
                 order by 1, 6, 2, 7"
            ),
            params,
        )
        .await?;

    let mut columns = by_table(columns);
    let mut indexes = by_table(indexes);
    let mut foreign_keys = by_table(foreign_keys);
    let mut constraints = by_table(constraints);
    Ok(objects
        .into_iter()
        .map(|object| {
            let of = |rows: &mut HashMap<String, Vec<Row>>| {
                rows.remove(&object.name).unwrap_or_default()
            };
            let (primary_key, indexes) = table_indexes(schema, &object.name, &of(&mut indexes));
            TableInfo {
                columns: table_columns(&of(&mut columns)),
                primary_key,
                indexes,
                foreign_keys: table_foreign_keys(&of(&mut foreign_keys)),
                constraints: table_constraints(&of(&mut constraints)),
                object,
            }
        })
        .collect())
}

fn table_columns(rows: &[Row]) -> Vec<ColumnInfo> {
    let number = |row: &[Option<String>], i| text(row, i).parse::<i64>().unwrap_or(0);
    rows.iter()
        .map(|row| ColumnInfo {
            name: text(row, 0),
            native_type: native_type(
                &text(row, 1),
                number(row, 2),
                number(row, 3),
                number(row, 4),
            ),
            nullable: flag(row, 5),
            default: row.get(6).cloned().flatten(),
            comment: row.get(7).cloned().flatten().filter(|c| !c.is_empty()),
        })
        .collect()
}

/// The primary key's columns and the indexes of `schema.name`.
fn table_indexes(schema: &str, name: &str, rows: &[Row]) -> (Vec<String>, Vec<IndexInfo>) {
    let mut indexes: Vec<(IndexInfo, String, Vec<String>)> = Vec::new();
    let mut primary_key = Vec::new();
    for row in rows {
        let index_name = text(row, 0);
        let column = text(row, 4);
        let column_sql = if flag(row, 5) {
            format!("[{column}] DESC")
        } else {
            format!("[{column}]")
        };
        if flag(row, 2) {
            primary_key.push(column.clone());
        }
        match indexes.last_mut() {
            Some((index, _, cols)) if index.name == index_name => cols.push(column_sql),
            _ => indexes.push((
                IndexInfo {
                    name: index_name,
                    unique: flag(row, 1),
                    primary: flag(row, 2),
                    definition: String::new(),
                },
                text(row, 3),
                vec![column_sql],
            )),
        }
    }
    let indexes = indexes
        .into_iter()
        .map(|(mut index, kind, cols)| {
            index.definition = if index.primary {
                format!("PRIMARY KEY {kind} ({})", cols.join(", "))
            } else {
                format!(
                    "CREATE {}{kind} INDEX [{}] ON [{schema}].[{name}] ({})",
                    if index.unique { "UNIQUE " } else { "" },
                    index.name,
                    cols.join(", ")
                )
            };
            index
        })
        .collect();
    (primary_key, indexes)
}

fn table_foreign_keys(rows: &[Row]) -> Vec<ForeignKeyInfo> {
    let mut foreign_keys: Vec<ForeignKeyInfo> = Vec::new();
    for row in rows {
        let fk_name = text(row, 0);
        match foreign_keys.last_mut() {
            Some(fk) if fk.name == fk_name => {
                fk.columns.push(text(row, 1));
                fk.referenced_columns.push(text(row, 4));
            }
            _ => foreign_keys.push(ForeignKeyInfo {
                name: fk_name,
                columns: vec![text(row, 1)],
                referenced_schema: text(row, 2),
                referenced_table: text(row, 3),
                referenced_columns: vec![text(row, 4)],
            }),
        }
    }
    foreign_keys
}

fn table_constraints(rows: &[Row]) -> Vec<ConstraintInfo> {
    let mut constraints: Vec<ConstraintInfo> = Vec::new();
    for row in rows {
        let constraint = text(row, 0);
        let kind = match text(row, 1).trim() {
            "PK" => ConstraintKind::PrimaryKey,
            "UQ" => ConstraintKind::Unique,
            _ => ConstraintKind::Check,
        };
        match constraints.last_mut() {
            Some(c)
                if c.name.as_deref() == Some(constraint.as_str())
                    && c.kind != ConstraintKind::Check =>
            {
                c.columns.push(text(row, 2));
            }
            _ => constraints.push(ConstraintInfo {
                name: Some(constraint),
                kind,
                columns: if kind == ConstraintKind::Check {
                    Vec::new()
                } else {
                    vec![text(row, 2)]
                },
                definition: if kind == ConstraintKind::Check {
                    spelaion_driver_api::check_definition(&text(row, 3))
                } else {
                    String::new()
                },
            }),
        }
    }
    for c in &mut constraints {
        let list = c
            .columns
            .iter()
            .map(|col| format!("[{col}]"))
            .collect::<Vec<_>>()
            .join(", ");
        match c.kind {
            ConstraintKind::PrimaryKey => c.definition = format!("PRIMARY KEY ({list})"),
            ConstraintKind::Unique => c.definition = format!("UNIQUE ({list})"),
            ConstraintKind::Check => {}
        }
    }
    constraints
}

/// The foreign keys pointing to `schema.name`, from any schema of the database.
pub async fn list_referencing_keys(
    conn: &SqlServerConnection,
    schema: &str,
    name: &str,
) -> Result<Vec<ReferencingKey>> {
    let rows = conn
        .rows(
            "select schema_name(pt.schema_id), pt.name, fk.name, pc.name, rc.name              from sys.foreign_keys fk              join sys.foreign_key_columns fkc on fkc.constraint_object_id = fk.object_id              join sys.tables pt on pt.object_id = fkc.parent_object_id              join sys.columns pc on pc.object_id = fkc.parent_object_id and pc.column_id = fkc.parent_column_id              join sys.columns rc on rc.object_id = fkc.referenced_object_id and rc.column_id = fkc.referenced_column_id              where fk.referenced_object_id = object_id(quotename(@P1) + '.' + quotename(@P2))              order by 1, 2, 3, fkc.constraint_column_id",
            vec![schema.to_string(), name.to_string()],
        )
        .await?;
    Ok(group_referencing_keys(&rows))
}

/// Rows of (schema, table, key, column, referenced column), ordered by key and position, as
/// one [`ReferencingKey`] per key.
fn group_referencing_keys(rows: &[Vec<Option<String>>]) -> Vec<ReferencingKey> {
    let mut keys: Vec<ReferencingKey> = Vec::new();
    for row in rows {
        let (schema, table, name) = (text(row, 0), text(row, 1), text(row, 2));
        match keys.last_mut() {
            Some(key) if key.schema == schema && key.table == table && key.name == name => {
                key.columns.push(text(row, 3));
                key.referenced_columns.push(text(row, 4));
            }
            _ => keys.push(ReferencingKey {
                schema,
                table,
                name,
                columns: vec![text(row, 3)],
                referenced_columns: vec![text(row, 4)],
            }),
        }
    }
    keys
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn types_read_like_create_table() {
        assert_eq!(native_type("nvarchar", 160, 0, 0), "nvarchar(80)");
        assert_eq!(native_type("varchar", -1, 0, 0), "varchar(max)");
        assert_eq!(native_type("decimal", 9, 12, 2), "decimal(12,2)");
        assert_eq!(native_type("datetime2", 8, 27, 7), "datetime2(7)");
        assert_eq!(native_type("int", 4, 10, 0), "int");
    }
}
