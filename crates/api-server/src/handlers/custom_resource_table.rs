//! Custom resources as a `meta.k8s.io/v1` Table, with the columns the CRD
//! names in `additionalPrinterColumns`.

use crate::handlers::table::{format_since, Table};
use rusternetes_common::resources::crd::{
    CustomResource, CustomResourceColumnDefinition, CustomResourceDefinition,
};
use serde_json::{json, Value};

pub fn custom_resource_table(
    crd: &CustomResourceDefinition,
    version: &str,
    resources: Vec<CustomResource>,
    resource_version: Option<String>,
) -> Table {
    let columns = crd
        .spec
        .versions
        .iter()
        .find(|v| v.name == version)
        .and_then(|v| v.additional_printer_columns.clone())
        .filter(|columns| !columns.is_empty())
        .unwrap_or_else(|| {
            vec![CustomResourceColumnDefinition {
                name: "Age".to_string(),
                type_: "date".to_string(),
                format: None,
                description: None,
                priority: None,
                json_path: ".metadata.creationTimestamp".to_string(),
            }]
        });

    let mut table = Table::new().add_column(
        "Name",
        "string",
        "name",
        "Name must be unique within a namespace.",
        0,
    );
    for column in &columns {
        table = table.add_column(
            &column.name,
            &column.type_,
            column.format.as_deref().unwrap_or_default(),
            column.description.as_deref().unwrap_or_default(),
            column.priority.unwrap_or_default(),
        );
    }
    for resource in resources {
        let object = json!(resource);
        let mut cells = vec![json!(resource.metadata.name)];
        cells.extend(
            columns
                .iter()
                .map(|column| cell(&column.type_, find(&object, &column.json_path))),
        );
        let metadata = json!({
            "apiVersion": "meta.k8s.io/v1",
            "kind": "PartialObjectMetadata",
            "metadata": object["metadata"],
        });
        table = table.add_row(cells, Some(metadata));
    }
    table.with_metadata(resource_version, None, None)
}

/// A value as its column type prints it. A missing value or one of another
/// type is an empty cell.
fn cell(column_type: &str, value: Option<&Value>) -> Value {
    let Some(value) = value.filter(|v| !v.is_null()) else {
        return Value::Null;
    };
    match (column_type, value) {
        ("string", Value::String(_)) => value.clone(),
        ("string", other) => json!(other.to_string()),
        ("integer", Value::Number(n)) => match n.as_i64() {
            Some(n) => json!(n),
            None => json!(n.as_f64().map(|n| n as i64)),
        },
        ("number", Value::Number(_)) | ("boolean", Value::Bool(_)) => value.clone(),
        ("date", Value::String(date)) => match chrono::DateTime::parse_from_rfc3339(date) {
            Ok(date) => json!(format_since(date.to_utc())),
            Err(_) => json!("<invalid>"),
        },
        _ => Value::Null,
    }
}

/// The first value at a CRD column's JSONPath: `.spec.size`,
/// `.metadata.labels.example\.com/zone`, `.spec.hosts[0]`,
/// `.metadata.annotations['example.com/zone']`,
/// `.status.conditions[?(@.type=="Ready")].status`.
fn find<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    if path.is_empty() {
        return Some(value);
    }
    if let Some(path) = path.strip_prefix('[') {
        if let Some(path) = path.strip_prefix("?(") {
            let (filter, rest) = path.split_once(")]")?;
            let (left, right) = filter.split_once("==")?;
            let left = left.trim().strip_prefix('@')?;
            let right = right.trim().trim_matches(['"', '\'']);
            return value
                .as_array()?
                .iter()
                .filter(|item| {
                    find(item, left).is_some_and(|found| match found {
                        Value::String(s) => s == right,
                        other => other.to_string() == right,
                    })
                })
                .find_map(|item| find(item, rest));
        }
        if let Some(path) = path.strip_prefix('\'') {
            let (key, rest) = path.split_once("']")?;
            return find(value.get(key.replace("\\.", "."))?, rest);
        }
        let (index, rest) = path.split_once(']')?;
        let items = value.as_array()?;
        if index == "*" {
            return items.iter().find_map(|item| find(item, rest));
        }
        let index: isize = index.parse().ok()?;
        let index = if index < 0 {
            items.len().checked_add_signed(index)?
        } else {
            index as usize
        };
        return find(items.get(index)?, rest);
    }

    let path = path.strip_prefix('.')?;
    let mut key = String::new();
    let mut chars = path.char_indices();
    let mut end = path.len();
    while let Some((at, c)) = chars.next() {
        match c {
            '\\' => key.extend(chars.next().map(|(_, escaped)| escaped)),
            '.' | '[' => {
                end = at;
                break;
            }
            _ => key.push(c),
        }
    }
    let rest = &path[end..];
    if key.is_empty() {
        // `.` alone, or `.['key']`.
        return if rest.starts_with('.') {
            None
        } else {
            find(value, rest)
        };
    }
    find(value.get(key)?, rest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_path_finds_its_value() {
        let object = json!({
            "metadata": {"labels": {"example.com/zone": "a"}},
            "spec": {"hosts": ["one", "two"]},
            "status": {"conditions": [
                {"type": "Synced", "status": "False"},
                {"type": "Ready", "status": "True", "n": 3}
            ]}
        });
        for (path, expected) in [
            (".spec.hosts[1]", json!("two")),
            (".spec.hosts[-1]", json!("two")),
            (".spec.hosts[*]", json!("one")),
            (r".metadata.labels.example\.com/zone", json!("a")),
            (".metadata.labels['example.com/zone']", json!("a")),
            (r".metadata.labels['example\.com/zone']", json!("a")),
            (
                r#".status.conditions[?(@.type=="Ready")].status"#,
                json!("True"),
            ),
            (
                ".status.conditions[?(@.type == 'Ready')].status",
                json!("True"),
            ),
            (".status.conditions[?(@.n==3)].type", json!("Ready")),
        ] {
            assert_eq!(find(&object, path), Some(&expected), "{path}");
        }
        for path in [
            ".spec.hosts[2]",
            ".spec.hosts[-3]",
            ".spec.missing.deeper",
            ".status.conditions[?(@.type==\"Gone\")].status",
            "..spec",
            ".spec.hosts[",
            "spec",
        ] {
            assert_eq!(find(&object, path), None, "{path}");
        }
    }

    #[test]
    fn a_cell_follows_its_column_type() {
        for (column_type, value, expected) in [
            ("string", json!("a"), json!("a")),
            ("string", json!(true), json!("true")),
            ("string", json!(["a", "b"]), json!(r#"["a","b"]"#)),
            ("integer", json!(3), json!(3)),
            ("integer", json!(3.7), json!(3)),
            ("integer", json!("3"), Value::Null),
            ("number", json!(0.5), json!(0.5)),
            ("boolean", json!(false), json!(false)),
            ("date", json!("yesterday"), json!("<invalid>")),
            ("string", Value::Null, Value::Null),
        ] {
            assert_eq!(cell(column_type, Some(&value)), expected, "{value}");
        }
        assert_eq!(cell("string", None), Value::Null);
        let hour_ago = (chrono::Utc::now() - chrono::Duration::minutes(61)).to_rfc3339();
        assert_eq!(cell("date", Some(&json!(hour_ago))), json!("1h"));
    }
}
