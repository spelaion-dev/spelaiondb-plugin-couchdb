//! CouchDB's answers as rows (SpelaionDB's ADR-056, point 3). A Mango query's `docs` are one
//! row per document, its fields as columns; a list of documents or of view rows (`_all_docs`, a
//! view, `_changes`) is one row per element; a list of names (`_all_dbs`) is one `value` column;
//! anything else (a document, a database's information, a write's answer) is one row.
//!
//! The columns are the fields the first batch has, in the order they are first seen (at most
//! 256), then a last column `…` that is always there. A column's type comes from the first
//! batch; a later field without a column, or a value of another type than its column's, goes
//! into `…` as part of a JSON object of that row's leftover fields. Nothing is lost and no
//! column changes type halfway through a result.

use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use serde_json::{Map, Value};
use spelaion_driver_api::{
    ColumnMeta, DriverError, ExecEvent, LogicalType, Notice, Result, ResultSchema,
};

/// The most columns a result gets before the rest go into `…`.
const MAX_COLUMNS: usize = 256;

/// The overflow column's name.
const OVERFLOW: &str = "…";

#[derive(Clone, Copy, PartialEq, Debug)]
enum Kind {
    Int,
    Float,
    Bool,
    Text,
    Json,
}

fn kind(v: &Value) -> Kind {
    match v {
        Value::Bool(_) => Kind::Bool,
        Value::Number(n) if n.is_i64() => Kind::Int,
        Value::Number(n) if n.is_f64() => Kind::Float,
        Value::String(_) => Kind::Text,
        _ => Kind::Json,
    }
}

/// The rows of an answer, and what the server warned about (Mango's `warning`, when no index
/// served the query).
fn rows(answer: Value) -> (Vec<Value>, Option<String>) {
    match answer {
        Value::Array(rows) => (rows, None),
        Value::Object(mut map) => {
            let warning = match map.get("warning") {
                Some(Value::String(text)) if map.get("docs").is_some_and(Value::is_array) => {
                    Some(text.clone())
                }
                _ => None,
            };
            // `_find`'s documents, a view's or `_all_docs`'s rows, `_changes`' results.
            for key in ["docs", "rows", "results"] {
                if map.get(key).is_some_and(Value::is_array)
                    && let Some(Value::Array(rows)) = map.remove(key)
                {
                    return (rows, warning);
                }
            }
            (vec![Value::Object(map)], None)
        }
        other => (vec![other], None),
    }
}

/// An answer as the events of one result.
pub fn events(answer: Value, batch_size: usize) -> Result<Vec<ExecEvent>> {
    let batch_size = batch_size.max(1);
    let (rows, warning) = rows(answer);
    let first = &rows[..rows.len().min(batch_size)];
    let mut names: Vec<String> = Vec::new();
    for row in first {
        match row.as_object() {
            Some(object) => {
                for key in object.keys() {
                    if key != OVERFLOW && names.len() < MAX_COLUMNS && !names.contains(key) {
                        names.push(key.clone());
                    }
                }
            }
            None => {
                if !names.iter().any(|n| n == "value") && names.len() < MAX_COLUMNS {
                    names.push("value".into());
                }
            }
        }
    }
    let kinds: Vec<Kind> = names
        .iter()
        .map(|name| {
            let mut values = first
                .iter()
                .map(|row| value(row, name))
                .filter(|v| !v.is_null());
            let Some(head) = values.next() else {
                return Kind::Json;
            };
            let head_kind = kind(&head);
            if values.all(|v| kind(&v) == head_kind) {
                head_kind
            } else {
                Kind::Json
            }
        })
        .collect();
    let mut columns: Vec<ColumnMeta> = names
        .iter()
        .zip(&kinds)
        .map(|(name, kind)| ColumnMeta {
            name: name.clone(),
            logical: match kind {
                Kind::Int => LogicalType::Int,
                Kind::Float => LogicalType::Float,
                Kind::Bool => LogicalType::Bool,
                Kind::Text => LogicalType::Text,
                Kind::Json => LogicalType::Json,
            },
            native_type: match kind {
                Kind::Int => "integer",
                Kind::Float => "number",
                Kind::Bool => "boolean",
                Kind::Text => "string",
                Kind::Json => "json",
            }
            .into(),
            native_id: None,
            origin: None,
        })
        .collect();
    columns.push(ColumnMeta {
        name: OVERFLOW.into(),
        logical: LogicalType::Json,
        native_type: "json".into(),
        native_id: None,
        origin: None,
    });
    let schema = Arc::new(ResultSchema::new(columns));
    let mut events = vec![ExecEvent::Columns(schema.clone())];
    for chunk in rows.chunks(batch_size) {
        events.push(ExecEvent::Batch(batch(&schema, &names, &kinds, chunk)?));
    }
    if let Some(message) = warning {
        events.push(ExecEvent::Notice(Notice {
            severity: "WARNING".into(),
            message,
        }));
    }
    events.push(ExecEvent::Done {
        rows_affected: None,
    });
    Ok(events)
}

/// A row's value for a column: an object's field, or the row itself in `value`.
fn value(row: &Value, name: &str) -> Value {
    match row {
        Value::Object(object) => object.get(name).cloned().unwrap_or(Value::Null),
        other if name == "value" => other.clone(),
        _ => Value::Null,
    }
}

fn batch(
    schema: &ResultSchema,
    names: &[String],
    kinds: &[Kind],
    chunk: &[Value],
) -> Result<RecordBatch> {
    // What no typed column took, per row: its fields without a column, and the values whose
    // type is not their column's.
    let mut leftovers: Vec<Map<String, Value>> = chunk
        .iter()
        .map(|row| row.as_object().cloned().unwrap_or_default())
        .collect();
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(names.len() + 1);
    for (name, column_kind) in names.iter().zip(kinds) {
        let values: Vec<Value> = chunk
            .iter()
            .enumerate()
            .map(|(i, row)| {
                let v = value(row, name);
                if v.is_null() || *column_kind == Kind::Json || kind(&v) == *column_kind {
                    leftovers[i].remove(name);
                    v
                } else {
                    Value::Null
                }
            })
            .collect();
        arrays.push(match column_kind {
            Kind::Int => Arc::new(Int64Array::from(
                values.iter().map(Value::as_i64).collect::<Vec<_>>(),
            )),
            Kind::Float => Arc::new(Float64Array::from(
                values.iter().map(Value::as_f64).collect::<Vec<_>>(),
            )),
            Kind::Bool => Arc::new(BooleanArray::from(
                values.iter().map(Value::as_bool).collect::<Vec<_>>(),
            )),
            Kind::Text => Arc::new(StringArray::from(
                values.iter().map(Value::as_str).collect::<Vec<_>>(),
            )),
            Kind::Json => Arc::new(StringArray::from(
                values
                    .iter()
                    .map(|v| (!v.is_null()).then(|| v.to_string()))
                    .collect::<Vec<_>>(),
            )),
        });
    }
    // A row that is not an object and has no `value` column (a result whose first batch was
    // all objects) keeps itself in `…`.
    let has_value = names.iter().any(|n| n == "value");
    let overflow: Vec<Option<String>> = chunk
        .iter()
        .zip(leftovers)
        .map(|(row, rest)| match row {
            Value::Object(_) => (!rest.is_empty()).then(|| Value::Object(rest).to_string()),
            _ if has_value => None,
            other => Some(other.to_string()),
        })
        .collect();
    arrays.push(Arc::new(StringArray::from(overflow)));
    RecordBatch::try_new(schema.arrow.clone(), arrays)
        .map_err(|e| DriverError::Other(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use serde_json::json;

    fn texts(batch: &RecordBatch, column: usize) -> Vec<Option<String>> {
        let array = batch
            .column(column)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        (0..array.len())
            .map(|i| (!array.is_null(i)).then(|| array.value(i).to_string()))
            .collect()
    }

    fn columns(events: &[ExecEvent]) -> Vec<(String, LogicalType)> {
        let ExecEvent::Columns(schema) = &events[0] else {
            panic!("columns first")
        };
        schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.logical))
            .collect()
    }

    #[test]
    fn mango_documents_are_rows_with_their_fields_in_order_and_the_warning_is_a_notice() {
        let events = events(
            json!({"docs": [
                {"_id": "alice", "_rev": "1-a", "name": "Alice", "age": 30, "admin": true},
                {"_id": "bob", "_rev": "1-b", "name": "Bob", "age": 41.5}
            ], "bookmark": "x", "warning": "No matching index found"}),
            100,
        )
        .unwrap();
        assert_eq!(
            columns(&events),
            [
                ("_id".into(), LogicalType::Text),
                ("_rev".into(), LogicalType::Text),
                ("name".into(), LogicalType::Text),
                ("age".into(), LogicalType::Json),
                ("admin".into(), LogicalType::Bool),
                ("…".into(), LogicalType::Json),
            ]
        );
        let ExecEvent::Batch(batch) = &events[1] else {
            panic!("a batch")
        };
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(texts(batch, 5), [None, None]);
        assert!(
            matches!(&events[2], ExecEvent::Notice(n) if n.message == "No matching index found")
        );
        assert!(matches!(events[3], ExecEvent::Done { .. }));
    }

    #[test]
    fn late_fields_and_changed_types_survive_in_the_overflow_column() {
        let events = events(
            json!({"docs": [{"_id": "a", "n": 1}, {"_id": "b", "n": "two", "late": [1]}]}),
            1,
        )
        .unwrap();
        let ExecEvent::Batch(second) = &events[2] else {
            panic!("second batch")
        };
        assert!(second.column(1).is_null(0));
        assert_eq!(
            serde_json::from_str::<Value>(texts(second, 2)[0].as_deref().unwrap()).unwrap(),
            json!({"n": "two", "late": [1]})
        );
    }

    #[test]
    fn view_rows_names_and_single_answers() {
        let view = events(
            json!({"total_rows": 2, "offset": 0, "rows": [
                {"id": "alice", "key": "Alice", "value": 1},
                {"id": "bob", "key": "Bob", "value": 2}
            ]}),
            100,
        )
        .unwrap();
        assert_eq!(columns(&view)[0].0, "id");
        let names = events(json!(["_replicator", "_users", "orders"]), 100).unwrap();
        assert_eq!(
            columns(&names),
            [
                ("value".into(), LogicalType::Text),
                ("…".into(), LogicalType::Json)
            ]
        );
        let ExecEvent::Batch(batch) = &names[1] else {
            panic!("a batch")
        };
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(texts(batch, 1), [None, None, None]);
        let written = events(json!({"ok": true, "id": "alice", "rev": "2-c"}), 100).unwrap();
        assert_eq!(columns(&written).len(), 4);
    }

    #[test]
    fn a_name_after_objects_keeps_itself_in_the_overflow_column() {
        let events = events(json!([{"a": 1}, "loose"]), 1).unwrap();
        let ExecEvent::Batch(batch) = &events[2] else {
            panic!("the second batch")
        };
        assert_eq!(texts(batch, 1), [Some("\"loose\"".into())]);
    }
}
