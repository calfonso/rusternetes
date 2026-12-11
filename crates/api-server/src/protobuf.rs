//! Generic Kubernetes protobuf-to-JSON decoder.
//!
//! Kubernetes wraps all protobuf-encoded resources in an `Unknown` envelope:
//!   k8s\0 + proto(Unknown { typeMeta, raw, contentEncoding, contentType })
//!
//! The `raw` field contains the native protobuf encoding of the resource
//! (e.g., apps/v1.Deployment). This module decodes native protobuf into
//! JSON using field number → name mappings generated from the upstream
//! Kubernetes `generated.proto` descriptors and Go `types.go` struct tags
//! (`scripts/generate-protobuf-schemas.py` → `protobuf_schemas.rs`).

use crate::protobuf_schemas::{GVK_SCHEMAS, SCHEMAS, SHORT_NAME_SCHEMAS};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use tracing::{debug, warn};

/// Wire types in protobuf encoding
const WIRE_VARINT: u8 = 0;
const WIRE_64BIT: u8 = 1;
const WIRE_LENGTH_DELIMITED: u8 = 2;
const WIRE_32BIT: u8 = 5;

/// Compact static field descriptor used by the generated schema table.
#[derive(Clone, Copy, Debug)]
#[allow(dead_code)]
pub(crate) enum FieldSpec {
    Str,
    Int,
    IntOmitZero,
    Bool,
    BoolOmitZero,
    Float,
    FloatOmitZero,
    Bytes,
    BytesOmitEmpty,
    IntOrString,
    JsonRaw,
    StringMap,
    BytesMap,
    Msg(&'static str),
    InlineMsg(&'static str),
    MsgMap(&'static str),
    RepStr,
    RepInt,
    RepBool,
    RepFloat,
    RepBytes,
    RepIntOrString,
    RepJsonRaw,
    RepMsg(&'static str),
}

impl FieldSpec {
    pub(crate) fn to_field_type(self) -> FieldType {
        match self {
            Self::Str => FieldType::String,
            Self::Int => FieldType::Int,
            Self::IntOmitZero => FieldType::IntOmitZero,
            Self::Bool => FieldType::Bool,
            Self::BoolOmitZero => FieldType::BoolOmitZero,
            Self::Float => FieldType::Float,
            Self::FloatOmitZero => FieldType::FloatOmitZero,
            Self::Bytes => FieldType::Bytes,
            Self::BytesOmitEmpty => FieldType::BytesOmitEmpty,
            Self::IntOrString => FieldType::IntOrString,
            Self::JsonRaw => FieldType::JsonRaw,
            Self::StringMap => FieldType::StringMap,
            Self::BytesMap => FieldType::BytesMap,
            Self::Msg(m) => FieldType::Message(m.to_owned()),
            Self::InlineMsg(m) => FieldType::InlineMessage(m.to_owned()),
            Self::MsgMap(m) => FieldType::MessageMap(m.to_owned()),
            Self::RepStr => FieldType::Repeated(Box::new(FieldType::String)),
            Self::RepInt => FieldType::Repeated(Box::new(FieldType::Int)),
            Self::RepBool => FieldType::Repeated(Box::new(FieldType::Bool)),
            Self::RepFloat => FieldType::Repeated(Box::new(FieldType::Float)),
            Self::RepBytes => FieldType::Repeated(Box::new(FieldType::Bytes)),
            Self::RepIntOrString => FieldType::Repeated(Box::new(FieldType::IntOrString)),
            Self::RepJsonRaw => FieldType::Repeated(Box::new(FieldType::JsonRaw)),
            Self::RepMsg(m) => FieldType::Repeated(Box::new(FieldType::Message(m.to_owned()))),
        }
    }
}

/// Describes how a protobuf field should be decoded to JSON
#[derive(Debug, Clone)]
pub enum FieldType {
    /// Scalar string field
    String,
    /// Scalar integer field (int32, int64, uint32, uint64)
    Int,
    /// Scalar integer field omitted when 0 (non-pointer Go field with `omitempty`)
    IntOmitZero,
    /// Scalar boolean field
    Bool,
    /// Scalar boolean field omitted when false (non-pointer Go field with `omitempty`)
    BoolOmitZero,
    /// Scalar floating-point field (double / float)
    Float,
    /// Scalar floating-point field omitted when 0.0 (non-pointer Go field with `omitempty`)
    FloatOmitZero,
    /// Nested message — value is the message type name for schema lookup
    Message(String),
    /// Nested message whose decoded fields merge inline into the parent JSON object (Go `,inline`)
    InlineMessage(String),
    /// map<string, string> — encoded as repeated MapEntry messages
    StringMap,
    /// map<string, bytes> — encoded as repeated MapEntry messages, values base64 encoded
    BytesMap,
    /// Repeated field — value is the element type
    Repeated(Box<FieldType>),
    /// Bytes field — base64 encode
    Bytes,
    /// Bytes field omitted when empty (non-pointer Go `[]byte` with `omitempty`)
    BytesOmitEmpty,
    /// IntOrString — K8s special type, try string first then int
    IntOrString,
    /// map<string, Message> — encoded as repeated MapEntry with key=string, value=message
    MessageMap(String),
    /// K8s JSON / RawExtension / FieldsV1 type — a message with a `raw` bytes field containing JSON
    JsonRaw,
}

/// Schema for a single protobuf message type
#[derive(Debug, Clone)]
pub struct MessageSchema {
    /// Map of field number → (json_field_name, field_type)
    pub fields: HashMap<u32, (String, FieldType)>,
}

/// Registry of all known K8s protobuf message schemas
pub struct ProtoRegistry {
    /// Map of fully-qualified proto message name → schema
    schemas: HashMap<String, MessageSchema>,
    /// Map of (apiVersion, kind) → fully-qualified proto message name
    gvk_schemas: HashMap<(String, String), String>,
    /// Map of short message name → preferred fully-qualified proto message name
    short_names: HashMap<String, String>,
}

impl Default for ProtoRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ProtoRegistry {
    /// Build the registry from the generated Kubernetes proto schema tables.
    pub fn new() -> Self {
        let mut schemas = HashMap::with_capacity(SCHEMAS.len());
        for &(fqn, field_specs) in SCHEMAS {
            let mut fields = HashMap::with_capacity(field_specs.len());
            for &(num, json_name, spec) in field_specs {
                fields.insert(num, (json_name.to_owned(), spec.to_field_type()));
            }
            schemas.insert(fqn.to_owned(), MessageSchema { fields });
        }

        let mut gvk_schemas = HashMap::with_capacity(GVK_SCHEMAS.len());
        for &(api_version, kind, fqn) in GVK_SCHEMAS {
            gvk_schemas.insert((api_version.to_owned(), kind.to_owned()), fqn.to_owned());
        }

        let mut short_names = HashMap::with_capacity(SHORT_NAME_SCHEMAS.len());
        for &(short_name, fqn) in SHORT_NAME_SCHEMAS {
            short_names.insert(short_name.to_owned(), fqn.to_owned());
        }

        Self {
            schemas,
            gvk_schemas,
            short_names,
        }
    }

    fn resolve_schema(&self, msg_type: &str) -> Option<&MessageSchema> {
        self.schemas.get(msg_type).or_else(|| {
            self.short_names
                .get(msg_type)
                .and_then(|fqn| self.schemas.get(fqn))
        })
    }

    /// Decode a protobuf message to JSON using the schema for the given message type.
    /// Accepts either a fully-qualified proto message name or a short message name.
    /// Returns None if the message type is not in the registry.
    pub fn decode_message(&self, msg_type: &str, data: &[u8]) -> Option<Value> {
        let schema = self.resolve_schema(msg_type)?;
        Some(self.decode_with_schema(schema, data))
    }

    /// Decode a protobuf message to JSON, resolving `(api_version, kind)` first before falling back to `kind`.
    pub fn decode_message_for_api_version(
        &self,
        api_version: &str,
        kind: &str,
        data: &[u8],
    ) -> Option<Value> {
        if let Some(schema_name) = self
            .gvk_schemas
            .get(&(api_version.to_string(), kind.to_string()))
        {
            return self.decode_message(schema_name, data);
        }

        self.decode_message(kind, data)
    }

    /// Decode protobuf bytes using a specific schema
    fn decode_with_schema(&self, schema: &MessageSchema, data: &[u8]) -> Value {
        let mut obj = Map::new();
        let mut repeated_fields: HashMap<String, Vec<Value>> = HashMap::new();
        let mut pos = 0;

        while pos < data.len() {
            let (tag, new_pos) = match read_varint(data, pos) {
                Some(v) => v,
                None => break,
            };
            pos = new_pos;
            let field_num = (tag >> 3) as u32;
            let wire_type = (tag & 0x07) as u8;

            match wire_type {
                WIRE_VARINT => {
                    let (value, new_pos) = match read_varint(data, pos) {
                        Some(v) => v,
                        None => break,
                    };
                    pos = new_pos;

                    if let Some((name, field_type)) = schema.fields.get(&field_num) {
                        if matches!(field_type, FieldType::IntOmitZero | FieldType::BoolOmitZero)
                            && value == 0
                        {
                            continue;
                        }
                        let is_bool = matches!(
                            field_type,
                            FieldType::Bool | FieldType::BoolOmitZero
                        ) || matches!(
                            field_type,
                            FieldType::Repeated(inner) if matches!(inner.as_ref(), FieldType::Bool | FieldType::BoolOmitZero)
                        );
                        let json_val = if is_bool {
                            Value::Bool(value != 0)
                        } else {
                            json!(value as i64)
                        };

                        match field_type {
                            FieldType::Repeated(_) => {
                                repeated_fields
                                    .entry(name.clone())
                                    .or_default()
                                    .push(json_val);
                            }
                            _ => {
                                obj.insert(name.clone(), json_val);
                            }
                        }
                    }
                }
                WIRE_64BIT => {
                    if pos + 8 > data.len() {
                        break;
                    }
                    let raw: [u8; 8] = data[pos..pos + 8].try_into().unwrap();
                    pos += 8;

                    if let Some((name, field_type)) = schema.fields.get(&field_num) {
                        let is_float = matches!(
                            field_type,
                            FieldType::Float | FieldType::FloatOmitZero
                        ) || matches!(
                            field_type,
                            FieldType::Repeated(inner) if matches!(inner.as_ref(), FieldType::Float | FieldType::FloatOmitZero)
                        );
                        if matches!(field_type, FieldType::FloatOmitZero)
                            && f64::from_le_bytes(raw) == 0.0
                        {
                            continue;
                        }
                        if matches!(field_type, FieldType::IntOmitZero)
                            && u64::from_le_bytes(raw) == 0
                        {
                            continue;
                        }
                        let json_val = if is_float {
                            json!(f64::from_le_bytes(raw))
                        } else {
                            json!(u64::from_le_bytes(raw))
                        };

                        match field_type {
                            FieldType::Repeated(_) => {
                                repeated_fields
                                    .entry(name.clone())
                                    .or_default()
                                    .push(json_val);
                            }
                            _ => {
                                obj.insert(name.clone(), json_val);
                            }
                        }
                    }
                }
                WIRE_LENGTH_DELIMITED => {
                    let (len, new_pos) = match read_varint(data, pos) {
                        Some(v) => v,
                        None => break,
                    };
                    pos = new_pos;
                    let len = len as usize;
                    if pos + len > data.len() {
                        break;
                    }
                    let field_data = &data[pos..pos + len];
                    pos += len;

                    if let Some((name, field_type)) = schema.fields.get(&field_num) {
                        // Go's go-to-protobuf always emits non-pointer string/[]byte fields as
                        // length-0 bytes on the wire even when unset (json:",omitempty").
                        // Omit empty scalar strings/bytes so Rust Option<String> decodes as None.
                        if matches!(field_type, FieldType::String | FieldType::BytesOmitEmpty)
                            && field_data.is_empty()
                        {
                            continue;
                        }

                        let json_val = self.decode_field_value(field_type, field_data);

                        match field_type {
                            FieldType::Repeated(_) => {
                                repeated_fields
                                    .entry(name.clone())
                                    .or_default()
                                    .push(json_val);
                            }
                            FieldType::StringMap => {
                                let (key, val) = decode_map_entry(field_data);
                                let map = obj
                                    .entry(name.clone())
                                    .or_insert_with(|| Value::Object(Map::new()));
                                if let Value::Object(ref mut m) = map {
                                    m.insert(key, Value::String(val));
                                }
                            }
                            FieldType::BytesMap => {
                                use base64::Engine;
                                let (key, val) = decode_map_entry_bytes(field_data);
                                let map = obj
                                    .entry(name.clone())
                                    .or_insert_with(|| Value::Object(Map::new()));
                                if let Value::Object(ref mut m) = map {
                                    m.insert(
                                        key,
                                        Value::String(
                                            base64::engine::general_purpose::STANDARD.encode(val),
                                        ),
                                    );
                                }
                            }
                            FieldType::MessageMap(ref msg_type) => {
                                let (key, val) =
                                    self.decode_message_map_entry(msg_type, field_data);
                                let map = obj
                                    .entry(name.clone())
                                    .or_insert_with(|| Value::Object(Map::new()));
                                if let Value::Object(ref mut m) = map {
                                    m.insert(key, val);
                                }
                            }
                            FieldType::InlineMessage(_) => {
                                if let Value::Object(inlined) = json_val {
                                    for (k, v) in inlined {
                                        obj.insert(k, v);
                                    }
                                }
                            }
                            _ => {
                                obj.insert(name.clone(), json_val);
                            }
                        }
                    }
                }
                WIRE_32BIT => {
                    if pos + 4 > data.len() {
                        break;
                    }
                    let raw: [u8; 4] = data[pos..pos + 4].try_into().unwrap();
                    pos += 4;

                    if let Some((name, field_type)) = schema.fields.get(&field_num) {
                        let is_float = matches!(
                            field_type,
                            FieldType::Float | FieldType::FloatOmitZero
                        ) || matches!(
                            field_type,
                            FieldType::Repeated(inner) if matches!(inner.as_ref(), FieldType::Float | FieldType::FloatOmitZero)
                        );
                        if matches!(field_type, FieldType::FloatOmitZero)
                            && f32::from_le_bytes(raw) == 0.0
                        {
                            continue;
                        }
                        if matches!(field_type, FieldType::IntOmitZero)
                            && u32::from_le_bytes(raw) == 0
                        {
                            continue;
                        }
                        let json_val = if is_float {
                            json!(f32::from_le_bytes(raw))
                        } else {
                            json!(u32::from_le_bytes(raw))
                        };

                        match field_type {
                            FieldType::Repeated(_) => {
                                repeated_fields
                                    .entry(name.clone())
                                    .or_default()
                                    .push(json_val);
                            }
                            _ => {
                                obj.insert(name.clone(), json_val);
                            }
                        }
                    }
                }
                _ => break,
            }
        }

        for (name, values) in repeated_fields {
            obj.insert(name, Value::Array(values));
        }

        Value::Object(obj)
    }

    /// Decode a single field value based on its type
    fn decode_field_value(&self, field_type: &FieldType, data: &[u8]) -> Value {
        match field_type {
            FieldType::String => Value::String(String::from_utf8_lossy(data).to_string()),
            FieldType::Bytes | FieldType::BytesOmitEmpty => {
                use base64::Engine;
                Value::String(base64::engine::general_purpose::STANDARD.encode(data))
            }
            FieldType::Message(msg_type) | FieldType::InlineMessage(msg_type) => {
                let short = msg_type.rsplit('.').next().unwrap_or(msg_type);

                if short == "Time" || short == "Timestamp" {
                    return decode_timestamp(data);
                }
                if short == "MicroTime" {
                    return decode_micro_timestamp(data);
                }
                if msg_type == "Duration"
                    || msg_type == "k8s.io.apimachinery.pkg.apis.meta.v1.Duration"
                {
                    return decode_duration(data);
                }
                if short == "Quantity" {
                    if let Some(Value::Object(mut m)) = self.decode_message(msg_type, data) {
                        if let Some(s) = m.remove("string") {
                            return s;
                        }
                    }
                    return Value::String(String::new());
                }
                if short == "ExtraValue" {
                    if let Some(Value::Object(mut m)) = self.decode_message(msg_type, data) {
                        if let Some(items) = m.remove("items") {
                            return items;
                        }
                    }
                    return Value::Array(Vec::new());
                }
                if short == "JSONSchemaPropsOrBool" {
                    if let Some(Value::Object(mut m)) = self.decode_message(msg_type, data) {
                        if let Some(schema) = m.remove("schema") {
                            return schema;
                        }
                        if let Some(allows @ Value::Bool(_)) = m.remove("allows") {
                            return allows;
                        }
                    }
                    return Value::Bool(false);
                }
                if short == "JSONSchemaPropsOrArray" {
                    if let Some(Value::Object(mut m)) = self.decode_message(msg_type, data) {
                        if let Some(arr) = m
                            .remove("jSONSchemas")
                            .or_else(|| m.remove("jsonSchemas"))
                            .filter(|v| v.as_array().is_some_and(|a| !a.is_empty()))
                        {
                            return arr;
                        }
                        if let Some(schema) = m.remove("schema") {
                            return schema;
                        }
                    }
                    return Value::Null;
                }
                if short == "JSONSchemaPropsOrStringArray" {
                    if let Some(Value::Object(mut m)) = self.decode_message(msg_type, data) {
                        if let Some(arr) = m
                            .remove("property")
                            .filter(|v| v.as_array().is_some_and(|a| !a.is_empty()))
                        {
                            return arr;
                        }
                        if let Some(schema) = m.remove("schema") {
                            return schema;
                        }
                    }
                    return Value::Null;
                }

                match self.decode_message(msg_type, data) {
                    Some(v) => v,
                    None => {
                        debug!("Unknown proto message type: {}", msg_type);
                        Value::Object(Map::new())
                    }
                }
            }
            FieldType::Int | FieldType::IntOmitZero => {
                if let Some((val, _)) = read_varint(data, 0) {
                    json!(val as i64)
                } else {
                    Value::Null
                }
            }
            FieldType::Float | FieldType::FloatOmitZero => {
                if data.len() == 8 {
                    json!(f64::from_le_bytes(data.try_into().unwrap()))
                } else if data.len() == 4 {
                    json!(f32::from_le_bytes(data.try_into().unwrap()))
                } else {
                    Value::Null
                }
            }
            FieldType::Bool | FieldType::BoolOmitZero => {
                if data.first() == Some(&1) {
                    Value::Bool(true)
                } else {
                    Value::Bool(false)
                }
            }
            FieldType::Repeated(inner) => self.decode_field_value(inner, data),
            FieldType::StringMap | FieldType::BytesMap | FieldType::MessageMap(_) => {
                Value::Object(Map::new())
            }
            FieldType::IntOrString => decode_int_or_string(data),
            FieldType::JsonRaw => {
                let mut pos = 0;
                while pos < data.len() {
                    let (tag, new_pos) = match read_varint(data, pos) {
                        Some(v) => v,
                        None => break,
                    };
                    pos = new_pos;
                    let field_num = (tag >> 3) as u32;
                    let wire_type = (tag & 0x07) as u8;
                    if wire_type == WIRE_LENGTH_DELIMITED && field_num == 1 {
                        let (len, new_pos) = match read_varint(data, pos) {
                            Some(v) => v,
                            None => break,
                        };
                        pos = new_pos;
                        let len = len as usize;
                        if pos + len <= data.len() {
                            let raw = &data[pos..pos + len];
                            if raw.starts_with(b"k8s\0") {
                                if let Some(json_bytes) = self.decode_k8s_resource(raw) {
                                    if let Ok(v) = serde_json::from_slice(&json_bytes) {
                                        return v;
                                    }
                                }
                            }
                            if let Ok(v) = serde_json::from_slice(raw) {
                                return v;
                            }
                            return Value::String(String::from_utf8_lossy(raw).to_string());
                        }
                    } else {
                        match wire_type {
                            WIRE_VARINT => {
                                let _ = read_varint(data, pos).map(|(_, p)| pos = p);
                            }
                            WIRE_64BIT => {
                                pos += 8;
                            }
                            WIRE_LENGTH_DELIMITED => {
                                if let Some((len, new_pos)) = read_varint(data, pos) {
                                    pos = new_pos + len as usize;
                                } else {
                                    break;
                                }
                            }
                            WIRE_32BIT => {
                                pos += 4;
                            }
                            _ => break,
                        }
                    }
                }
                Value::Null
            }
        }
    }

    /// Decode a protobuf map entry where value is a message type
    fn decode_message_map_entry(&self, msg_type: &str, data: &[u8]) -> (String, Value) {
        let mut key = String::new();
        let mut val_bytes: Option<&[u8]> = None;
        let mut pos = 0;

        while pos < data.len() {
            let (tag, new_pos) = match read_varint(data, pos) {
                Some(v) => v,
                None => break,
            };
            pos = new_pos;
            let field_num = (tag >> 3) as u32;
            let wire_type = (tag & 0x07) as u8;
            if wire_type == WIRE_LENGTH_DELIMITED {
                let (len, new_pos) = match read_varint(data, pos) {
                    Some(v) => v,
                    None => break,
                };
                pos = new_pos;
                let len = len as usize;
                if pos + len > data.len() {
                    break;
                }
                match field_num {
                    1 => {
                        key = String::from_utf8_lossy(&data[pos..pos + len]).to_string();
                    }
                    2 => {
                        val_bytes = Some(&data[pos..pos + len]);
                    }
                    _ => {}
                }
                pos += len;
            } else if wire_type == WIRE_VARINT {
                let (_, new_pos) = match read_varint(data, pos) {
                    Some(v) => v,
                    None => break,
                };
                pos = new_pos;
            } else if wire_type == WIRE_64BIT {
                pos += 8;
            } else if wire_type == WIRE_32BIT {
                pos += 4;
            } else {
                break;
            }
        }

        let val = self.decode_field_value(
            &FieldType::Message(msg_type.to_string()),
            val_bytes.unwrap_or(&[]),
        );
        (key, val)
    }

    /// Decode a full K8s protobuf-encoded resource (with k8s\0 prefix) to JSON.
    /// Returns json_bytes on success.
    pub fn decode_k8s_resource(&self, data: &[u8]) -> Option<Vec<u8>> {
        if data.len() < 5 || &data[0..4] != b"k8s\0" {
            return None;
        }
        let envelope = &data[4..];

        let mut api_version = String::new();
        let mut kind = String::new();
        let mut raw_bytes: Option<&[u8]> = None;

        let mut pos = 0;
        while pos < envelope.len() {
            let (tag, new_pos) = read_varint(envelope, pos)?;
            pos = new_pos;
            let field_num = (tag >> 3) as u32;
            let wire_type = (tag & 0x07) as u8;

            if wire_type == WIRE_LENGTH_DELIMITED {
                let (len, new_pos) = read_varint(envelope, pos)?;
                pos = new_pos;
                let len = len as usize;
                if pos + len > envelope.len() {
                    break;
                }
                let field_data = &envelope[pos..pos + len];
                pos += len;

                match field_num {
                    1 => {
                        let mut tp = 0;
                        while tp < field_data.len() {
                            let (t, ntp) = read_varint(field_data, tp)?;
                            tp = ntp;
                            let fnum = (t >> 3) as u32;
                            let wt = (t & 0x07) as u8;
                            if wt == WIRE_LENGTH_DELIMITED {
                                let (slen, ntp) = read_varint(field_data, tp)?;
                                tp = ntp;
                                let slen = slen as usize;
                                if tp + slen <= field_data.len() {
                                    if let Ok(s) = std::str::from_utf8(&field_data[tp..tp + slen]) {
                                        match fnum {
                                            1 => api_version = s.to_string(),
                                            2 => kind = s.to_string(),
                                            _ => {}
                                        }
                                    }
                                }
                                tp += slen;
                            } else if wt == WIRE_VARINT {
                                let (_, ntp) = read_varint(field_data, tp)?;
                                tp = ntp;
                            } else {
                                break;
                            }
                        }
                    }
                    2 => {
                        raw_bytes = Some(field_data);
                    }
                    _ => {}
                }
            } else if wire_type == WIRE_VARINT {
                let (_, new_pos) = read_varint(envelope, pos)?;
                pos = new_pos;
            } else if wire_type == WIRE_64BIT {
                pos += 8;
            } else if wire_type == WIRE_32BIT {
                pos += 4;
            } else {
                break;
            }
        }

        if api_version.is_empty() || kind.is_empty() {
            return None;
        }

        let raw = raw_bytes.unwrap_or(&[]);

        if !raw.is_empty() && (raw[0] == b'{' || raw[0] == b'[') {
            return Some(raw.to_vec());
        }

        if let Some(json_obj) = self.decode_message_for_api_version(&api_version, &kind, raw) {
            let result = match json_obj {
                Value::Object(m) => {
                    let mut ordered = Map::new();
                    ordered.insert("apiVersion".into(), Value::String(api_version));
                    ordered.insert("kind".into(), Value::String(kind));
                    for (k, v) in m {
                        ordered.insert(k, v);
                    }
                    Value::Object(ordered)
                }
                other => other,
            };

            serde_json::to_vec(&result).ok()
        } else {
            warn!(
                "No schema found for apiVersion '{}' kind '{}', cannot decode protobuf",
                api_version, kind
            );
            None
        }
    }
}

// ========== Helper functions ==========

/// Read a varint from data starting at pos. Returns (value, new_pos).
fn read_varint(data: &[u8], mut pos: usize) -> Option<(u64, usize)> {
    let mut value: u64 = 0;
    let mut shift = 0;
    loop {
        if pos >= data.len() {
            return None;
        }
        let b = data[pos] as u64;
        pos += 1;
        value |= (b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Some((value, pos));
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
}

/// Decode a protobuf map entry (field 1 = key, field 2 = value, both strings)
fn decode_map_entry(data: &[u8]) -> (String, String) {
    let (key, val) = decode_map_entry_bytes(data);
    (key, String::from_utf8(val).unwrap_or_default())
}

/// Decode a protobuf map entry (field 1 = key string, field 2 = value bytes)
fn decode_map_entry_bytes(data: &[u8]) -> (String, Vec<u8>) {
    let mut key = String::new();
    let mut val = Vec::new();
    let mut pos = 0;
    while pos < data.len() {
        let (tag, new_pos) = match read_varint(data, pos) {
            Some(v) => v,
            None => break,
        };
        pos = new_pos;
        let field_num = (tag >> 3) as u32;
        let wire_type = (tag & 0x07) as u8;
        if wire_type == WIRE_LENGTH_DELIMITED {
            let (len, new_pos) = match read_varint(data, pos) {
                Some(v) => v,
                None => break,
            };
            pos = new_pos;
            let len = len as usize;
            if pos + len > data.len() {
                break;
            }
            match field_num {
                1 => {
                    if let Ok(s) = std::str::from_utf8(&data[pos..pos + len]) {
                        key = s.to_string();
                    }
                }
                2 => val = data[pos..pos + len].to_vec(),
                _ => {}
            }
            pos += len;
        } else if wire_type == WIRE_VARINT {
            let (_, new_pos) = match read_varint(data, pos) {
                Some(v) => v,
                None => break,
            };
            pos = new_pos;
        } else {
            break;
        }
    }
    (key, val)
}

/// Decode a K8s Timestamp protobuf to RFC3339 string
fn decode_timestamp(data: &[u8]) -> Value {
    let mut seconds: i64 = 0;
    let mut nanos: i32 = 0;
    let mut pos = 0;
    while pos < data.len() {
        let (tag, new_pos) = match read_varint(data, pos) {
            Some(v) => v,
            None => break,
        };
        pos = new_pos;
        let field_num = (tag >> 3) as u32;
        let wire_type = (tag & 0x07) as u8;
        if wire_type == WIRE_VARINT {
            let (val, new_pos) = match read_varint(data, pos) {
                Some(v) => v,
                None => break,
            };
            pos = new_pos;
            match field_num {
                1 => seconds = val as i64,
                2 => nanos = val as i32,
                _ => {}
            }
        } else {
            break;
        }
    }
    if seconds == 0 && nanos == 0 {
        return Value::Null;
    }
    let dt = chrono::DateTime::from_timestamp(seconds, nanos as u32);
    match dt {
        Some(dt) => Value::String(dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()),
        None => Value::String(format!("{}s", seconds)),
    }
}

/// Decode a K8s MicroTime (a Timestamp proto) to RFC3339 with microseconds.
fn decode_micro_timestamp(data: &[u8]) -> Value {
    let mut seconds: i64 = 0;
    let mut nanos: i64 = 0;
    let mut pos = 0;
    while pos < data.len() {
        let Some((tag, p)) = read_varint(data, pos) else {
            break;
        };
        if (tag & 0x07) as u8 != WIRE_VARINT {
            break;
        }
        let Some((val, p)) = read_varint(data, p) else {
            break;
        };
        pos = p;
        match tag >> 3 {
            1 => seconds = val as i64,
            2 => nanos = val as i64,
            _ => {}
        }
    }
    if seconds == 0 && nanos == 0 {
        return Value::Null;
    }
    match chrono::DateTime::from_timestamp(seconds, nanos as u32) {
        Some(dt) => Value::String(dt.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string()),
        None => Value::String(format!("{}s", seconds)),
    }
}

/// Decode a K8s metav1.Duration (nanoseconds in field 1) to a Go-compatible duration string.
fn decode_duration(data: &[u8]) -> Value {
    let mut nanos: i64 = 0;
    let mut pos = 0;
    while pos < data.len() {
        let Some((tag, p)) = read_varint(data, pos) else {
            break;
        };
        if (tag & 0x07) as u8 != WIRE_VARINT {
            break;
        }
        let Some((val, p)) = read_varint(data, p) else {
            break;
        };
        pos = p;
        if (tag >> 3) == 1 {
            nanos = val as i64;
        }
    }

    if nanos == 0 {
        return Value::String("0s".into());
    }
    let sign = if nanos < 0 { "-" } else { "" };
    let abs = nanos.unsigned_abs();
    if abs.is_multiple_of(1_000_000_000) {
        Value::String(format!("{sign}{}s", abs / 1_000_000_000))
    } else if abs.is_multiple_of(1_000_000) {
        Value::String(format!("{sign}{}ms", abs / 1_000_000))
    } else if abs.is_multiple_of(1_000) {
        Value::String(format!("{sign}{}µs", abs / 1_000))
    } else {
        Value::String(format!("{sign}{abs}ns"))
    }
}

/// Decode K8s IntOrString protobuf message
/// Proto: message IntOrString { int64 type = 1; int32 intVal = 2; string strVal = 3; }
fn decode_int_or_string(data: &[u8]) -> Value {
    let mut kind: i64 = 0; // 0 = int, 1 = string
    let mut int_val: i64 = 0;
    let mut str_val = String::new();
    let mut pos = 0;
    while pos < data.len() {
        let (tag, new_pos) = match read_varint(data, pos) {
            Some(v) => v,
            None => break,
        };
        pos = new_pos;
        let field_num = (tag >> 3) as u32;
        let wire_type = (tag & 0x07) as u8;
        if wire_type == WIRE_VARINT {
            let (val, new_pos) = match read_varint(data, pos) {
                Some(v) => v,
                None => break,
            };
            pos = new_pos;
            match field_num {
                1 => kind = val as i64,
                2 => int_val = val as i64,
                _ => {}
            }
        } else if wire_type == WIRE_LENGTH_DELIMITED {
            let (len, new_pos) = match read_varint(data, pos) {
                Some(v) => v,
                None => break,
            };
            pos = new_pos;
            let len = len as usize;
            if pos + len > data.len() {
                break;
            }
            if field_num == 3 {
                str_val = String::from_utf8_lossy(&data[pos..pos + len]).to_string();
            }
            pos += len;
        } else {
            break;
        }
    }
    if kind == 1 {
        Value::String(str_val)
    } else {
        json!(int_val)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_varint() {
        assert_eq!(read_varint(&[0x08], 0), Some((8, 1)));
        assert_eq!(read_varint(&[0x96, 0x01], 0), Some((150, 2)));
        assert_eq!(read_varint(&[0xac, 0x02], 0), Some((300, 2)));
    }

    #[test]
    fn decodes_a_lease_spec_with_micro_time() {
        let registry = ProtoRegistry::new();
        // holderIdentity "a", leaseDurationSeconds 15, renewTime {seconds: 1, nanos: 5000}
        let data = [
            0x0a, 0x01, b'a', 0x10, 0x0f, 0x22, 0x05, 0x08, 0x01, 0x10, 0x88, 0x27,
        ];
        let v = registry
            .decode_message("LeaseSpec", &data)
            .expect("LeaseSpec schema");
        assert_eq!(v["holderIdentity"], "a");
        assert_eq!(v["leaseDurationSeconds"], 15);
        assert_eq!(v["renewTime"], "1970-01-01T00:00:01.000005Z");
    }

    #[test]
    fn test_decode_simple_message() {
        let registry = ProtoRegistry::new();
        let map_entry = {
            let mut buf = Vec::new();
            buf.extend_from_slice(&[0x0a, 0x03]);
            buf.extend_from_slice(b"app");
            buf.extend_from_slice(&[0x12, 0x05]);
            buf.extend_from_slice(b"nginx");
            buf
        };

        let mut label_selector = Vec::new();
        label_selector.push(0x0a);
        label_selector.push(map_entry.len() as u8);
        label_selector.extend_from_slice(&map_entry);

        let result = registry.decode_message("LabelSelector", &label_selector);
        assert!(result.is_some());
        let val = result.unwrap();
        assert_eq!(
            val.pointer("/matchLabels/app"),
            Some(&Value::String("nginx".into()))
        );
    }

    #[test]
    fn apiservice_protobuf_preserves_the_remote_service_and_ca() {
        fn field(tag: u8, data: &[u8]) -> Vec<u8> {
            let mut result = vec![tag, data.len() as u8];
            result.extend_from_slice(data);
            result
        }

        let mut service = field(0x0a, b"wardle");
        service.extend(field(0x12, b"sample-api"));
        service.extend([0x18, 0x93, 0x3a]); // 7443
        let mut spec = field(0x0a, &service);
        spec.extend(field(0x12, b"wardle.example.com"));
        spec.extend(field(0x1a, b"v1alpha1"));
        spec.extend(field(0x2a, &[0xff, 0]));
        spec.extend([0x38, 100, 0x40, 120]);
        let service = field(0x12, &spec);

        let decoded = ProtoRegistry::new()
            .decode_message("APIService", &service)
            .unwrap();

        assert_eq!(
            decoded["spec"]["service"],
            json!({
                "namespace": "wardle", "name": "sample-api", "port": 7443,
            })
        );
        assert_eq!(decoded["spec"]["group"], "wardle.example.com");
        assert_eq!(decoded["spec"]["version"], "v1alpha1");
        assert_eq!(decoded["spec"]["caBundle"], "/wA=");
        assert_eq!(decoded["spec"]["groupPriorityMinimum"], 100);
        assert_eq!(decoded["spec"]["versionPriority"], 120);
    }

    /// Encode a map<string, bytes> field holding one entry.
    fn map_field(field_tag: u8, key: &str, value: &[u8]) -> Vec<u8> {
        let mut entry = vec![0x0a, key.len() as u8];
        entry.extend_from_slice(key.as_bytes());
        entry.push(0x12);
        entry.push(value.len() as u8);
        entry.extend_from_slice(value);
        let mut field = vec![field_tag, entry.len() as u8];
        field.extend_from_slice(&entry);
        field
    }

    #[test]
    fn test_decode_secret_data_is_base64() {
        let registry = ProtoRegistry::new();
        let secret = map_field(0x12, "release", b"H4sIAAAAAAAC");

        let val = registry.decode_message("Secret", &secret).unwrap();
        assert_eq!(
            val.pointer("/data/release"),
            Some(&Value::String("SDRzSUFBQUFBQUFD".into()))
        );
    }

    #[test]
    fn test_decode_secret_data_keeps_non_utf8_bytes() {
        let registry = ProtoRegistry::new();
        let secret = map_field(0x12, "key", &[0xff, 0x00, 0x8b, 0x1f]);

        let val = registry.decode_message("Secret", &secret).unwrap();
        assert_eq!(
            val.pointer("/data/key"),
            Some(&Value::String("/wCLHw==".into()))
        );
    }

    #[test]
    fn test_decode_configmap_binary_data_is_base64() {
        let registry = ProtoRegistry::new();
        let configmap = map_field(0x1a, "blob", &[0x00, 0x01, 0xfe]);

        let val = registry.decode_message("ConfigMap", &configmap).unwrap();
        assert_eq!(
            val.pointer("/binaryData/blob"),
            Some(&Value::String("AAH+".into()))
        );
    }

    #[test]
    fn test_decode_configmap_data_stays_plain_string() {
        let registry = ProtoRegistry::new();
        let configmap = map_field(0x12, "Corefile", b"hello");

        let val = registry.decode_message("ConfigMap", &configmap).unwrap();
        assert_eq!(
            val.pointer("/data/Corefile"),
            Some(&Value::String("hello".into()))
        );
    }

    #[test]
    fn test_decode_deployment_spec_with_template() {
        let registry = ProtoRegistry::new();

        let mut spec = Vec::new();
        spec.push(0x08);
        spec.push(0x01);

        let mut template = Vec::new();
        let mut pod_spec = Vec::new();
        let mut container = Vec::new();
        container.push(0x0a);
        container.push(0x04);
        container.extend_from_slice(b"test");
        container.push(0x12);
        container.push(0x05);
        container.extend_from_slice(b"nginx");

        pod_spec.push(0x12);
        pod_spec.push(container.len() as u8);
        pod_spec.extend_from_slice(&container);

        template.push(0x12);
        template.push(pod_spec.len() as u8);
        template.extend_from_slice(&pod_spec);

        spec.push(0x1a);
        spec.push(template.len() as u8);
        spec.extend_from_slice(&template);

        let result = registry.decode_message("DeploymentSpec", &spec);
        assert!(result.is_some());
        let val = result.unwrap();

        assert_eq!(val.get("replicas"), Some(&json!(1)));

        let tmpl = val.get("template").expect("template should exist");
        let spec_inner = tmpl.get("spec").expect("template.spec should exist");
        let containers = spec_inner
            .get("containers")
            .expect("containers should exist");
        assert!(containers.is_array());
        let first = &containers.as_array().unwrap()[0];
        assert_eq!(first.get("name"), Some(&Value::String("test".into())));
        assert_eq!(first.get("image"), Some(&Value::String("nginx".into())));
    }

    fn push_varint(buf: &mut Vec<u8>, mut val: u64) {
        loop {
            let b = (val & 0x7f) as u8;
            val >>= 7;
            if val == 0 {
                buf.push(b);
                break;
            }
            buf.push(b | 0x80);
        }
    }

    fn pb_bytes(field_num: u32, data: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        push_varint(&mut out, ((field_num as u64) << 3) | 2);
        push_varint(&mut out, data.len() as u64);
        out.extend_from_slice(data);
        out
    }

    fn pb_str(field_num: u32, s: &str) -> Vec<u8> {
        pb_bytes(field_num, s.as_bytes())
    }

    fn pb_varint(field_num: u32, val: u64) -> Vec<u8> {
        let mut out = Vec::new();
        push_varint(&mut out, (field_num as u64) << 3);
        push_varint(&mut out, val);
        out
    }

    fn pb_f64(field_num: u32, val: f64) -> Vec<u8> {
        let mut out = Vec::new();
        push_varint(&mut out, ((field_num as u64) << 3) | 1);
        out.extend_from_slice(&val.to_le_bytes());
        out
    }

    fn pb_f32(field_num: u32, val: f32) -> Vec<u8> {
        let mut out = Vec::new();
        push_varint(&mut out, ((field_num as u64) << 3) | 5);
        out.extend_from_slice(&val.to_le_bytes());
        out
    }

    fn pb_quantity_map_entry(field_num: u32, key: &str, quantity: &str) -> Vec<u8> {
        let qty_msg = pb_str(1, quantity);
        let mut entry = pb_str(1, key);
        entry.extend(pb_bytes(2, &qty_msg));
        pb_bytes(field_num, &entry)
    }

    fn pb_extra_map_entry(field_num: u32, key: &str, values: &[&str]) -> Vec<u8> {
        let mut extra_val = Vec::new();
        for v in values {
            extra_val.extend(pb_str(1, v));
        }
        let mut entry = pb_str(1, key);
        entry.extend(pb_bytes(2, &extra_val));
        pb_bytes(field_num, &entry)
    }

    fn pb_envelope(api_version: &str, kind: &str, raw: Option<&[u8]>) -> Vec<u8> {
        let mut type_meta = pb_str(1, api_version);
        type_meta.extend(pb_str(2, kind));

        let mut env = b"k8s\0".to_vec();
        env.extend(pb_bytes(1, &type_meta));
        if let Some(raw_bytes) = raw {
            env.extend(pb_bytes(2, raw_bytes));
        }
        env
    }

    #[test]
    fn all_schema_message_references_resolve() {
        fn check_field_type(
            registry: &ProtoRegistry,
            parent: &str,
            field_name: &str,
            ft: &FieldType,
        ) {
            match ft {
                FieldType::Message(m) | FieldType::InlineMessage(m) | FieldType::MessageMap(m) => {
                    assert!(
                        registry.resolve_schema(m).is_some(),
                        "Schema '{parent}' field '{field_name}' references missing schema '{m}'"
                    );
                }
                FieldType::Repeated(inner) => {
                    check_field_type(registry, parent, field_name, inner);
                }
                _ => {}
            }
        }

        let registry = ProtoRegistry::new();
        for (schema_name, schema) in &registry.schemas {
            for (field_name, ft) in schema.fields.values() {
                check_field_type(&registry, schema_name, field_name, ft);
            }
        }

        for ((api_version, kind), target) in &registry.gvk_schemas {
            assert!(
                registry.schemas.contains_key(target),
                "gvk ({api_version}, {kind}) references missing schema '{target}'"
            );
        }

        for (short, target) in &registry.short_names {
            assert!(
                registry.schemas.contains_key(target),
                "short_name '{short}' references missing schema '{target}'"
            );
        }
    }

    #[test]
    fn decodes_hydrophone_pod_wire_encoding_without_empty_string_poisoning() {
        let registry = ProtoRegistry::new();

        // ObjectMeta as emitted by go-to-protobuf: empty uid/resourceVersion/generateName on wire
        let mut meta = pb_str(1, "conformance");
        meta.extend(pb_str(2, ""));
        meta.extend(pb_str(3, "conformance"));
        meta.extend(pb_str(5, ""));
        meta.extend(pb_str(6, ""));
        meta.extend(pb_varint(7, 0));
        let mut zero_ts = pb_varint(1, 0);
        zero_ts.extend(pb_varint(2, 0));
        meta.extend(pb_bytes(8, &zero_ts));

        // Volume with EmptyDir { medium: "" } on the wire
        let empty_dir = pb_str(1, "");
        let vol_source = pb_bytes(2, &empty_dir);
        let mut volume = pb_str(1, "results");
        volume.extend(pb_bytes(2, &vol_source));

        // VolumeMount as emitted by VolumeMount.MarshalToSizedBuffer:
        // name="results", readOnly=false, mountPath="/tmp/results", subPath="", subPathExpr=""
        let mut vol_mount = pb_str(1, "results");
        vol_mount.extend(pb_varint(2, 0));
        vol_mount.extend(pb_str(3, "/tmp/results"));
        vol_mount.extend(pb_str(4, ""));
        vol_mount.extend(pb_str(6, ""));

        // ContainerPort with go-to-protobuf zero hostPort (field 2 = 0) and containerPort 9080 (field 3)
        let mut container_port = pb_str(1, "http");
        container_port.extend(pb_varint(2, 0));
        container_port.extend(pb_varint(3, 9080));
        container_port.extend(pb_str(4, "TCP"));
        container_port.extend(pb_str(5, ""));

        // Container with go-to-protobuf empty workingDir, terminationMessagePath, imagePullPolicy
        let mut container = pb_str(1, "conformance-container");
        container.extend(pb_str(2, "registry.k8s.io/conformance:v1.37.2"));
        container.extend(pb_str(5, ""));
        container.extend(pb_bytes(6, &container_port));
        container.extend(pb_bytes(9, &vol_mount));
        container.extend(pb_str(13, ""));
        container.extend(pb_str(14, ""));
        container.extend(pb_varint(16, 0));
        container.extend(pb_varint(17, 0));
        container.extend(pb_varint(18, 0));
        container.extend(pb_str(20, ""));

        // PodSpec as emitted by PodSpec.MarshalToSizedBuffer
        let mut pod_spec = pb_bytes(1, &volume);
        pod_spec.extend(pb_bytes(2, &container));
        pod_spec.extend(pb_str(3, "Never"));
        pod_spec.extend(pb_str(6, ""));
        pod_spec.extend(pb_str(8, "conformance-sa"));
        pod_spec.extend(pb_str(9, ""));
        pod_spec.extend(pb_str(10, ""));
        pod_spec.extend(pb_varint(11, 0));
        pod_spec.extend(pb_varint(12, 0));
        pod_spec.extend(pb_varint(13, 0));
        pod_spec.extend(pb_str(16, ""));
        pod_spec.extend(pb_str(17, ""));
        pod_spec.extend(pb_str(19, ""));
        pod_spec.extend(pb_str(24, ""));

        let mut pod_status = pb_str(1, "");
        pod_status.extend(pb_str(3, ""));
        pod_status.extend(pb_str(4, ""));
        pod_status.extend(pb_str(5, ""));
        pod_status.extend(pb_str(6, ""));
        pod_status.extend(pb_str(9, ""));

        let mut raw_pod = pb_bytes(1, &meta);
        raw_pod.extend(pb_bytes(2, &pod_spec));
        raw_pod.extend(pb_bytes(3, &pod_status));

        let envelope = pb_envelope("v1", "Pod", Some(&raw_pod));
        let json_bytes = registry
            .decode_k8s_resource(&envelope)
            .expect("Pod protobuf should decode");

        let pod: rusternetes_common::resources::Pod =
            serde_json::from_slice(&json_bytes).expect("Decoded Pod JSON must deserialize");

        assert_eq!(pod.metadata.name, "conformance");
        assert_eq!(pod.metadata.namespace.as_deref(), Some("conformance"));
        assert_eq!(pod.metadata.generate_name, None);
        assert_eq!(pod.metadata.resource_version, None);

        let spec = pod.spec.as_ref().expect("PodSpec present");
        assert_eq!(spec.dns_policy, None);
        assert_eq!(spec.service_account, None);
        assert_eq!(spec.hostname, None);
        assert_eq!(spec.subdomain, None);
        assert_eq!(spec.scheduler_name, None);
        assert_eq!(spec.priority_class_name, None);
        assert!(spec.host_aliases.is_none());
        assert_eq!(spec.host_pid, None);
        assert_eq!(spec.host_ipc, None);

        let volumes = spec.volumes.as_ref().expect("volumes present");
        assert_eq!(volumes.len(), 1);
        assert_eq!(volumes[0].name, "results");
        let empty_dir_decoded = volumes[0].empty_dir.as_ref().expect("emptyDir present");
        assert_eq!(empty_dir_decoded.medium, None);

        assert_eq!(spec.containers.len(), 1);
        let c = &spec.containers[0];
        assert_eq!(c.working_dir, None);
        assert_eq!(c.termination_message_path, None);
        assert_eq!(c.image_pull_policy, None);
        let ports = c.ports.as_ref().expect("ports present");
        assert_eq!(ports.len(), 1);
        assert_eq!(ports[0].container_port, 9080);
        assert_eq!(ports[0].host_port, None);

        let mounts = c.volume_mounts.as_ref().expect("volumeMounts present");
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].name, "results");
        assert_eq!(mounts[0].mount_path, "/tmp/results");
        assert_eq!(mounts[0].sub_path, None);
        assert_eq!(mounts[0].sub_path_expr, None);

        let params = HashMap::new();
        let warnings =
            crate::handlers::validation::validate_strict_fields(&params, &json_bytes, &pod)
                .expect("strict validation must pass");
        assert!(warnings.is_empty());
    }

    #[test]
    fn decodes_resource_requirements_quantity_map_and_claims() {
        let registry = ProtoRegistry::new();

        let mut claim = pb_str(1, "gpu-claim");
        claim.extend(pb_str(2, "gpu-req"));

        let mut rr = pb_quantity_map_entry(1, "cpu", "500m");
        rr.extend(pb_quantity_map_entry(1, "memory", "128Mi"));
        rr.extend(pb_quantity_map_entry(2, "cpu", "100m"));
        rr.extend(pb_quantity_map_entry(2, "memory", "64Mi"));
        rr.extend(pb_bytes(3, &claim));

        let val = registry
            .decode_message("ResourceRequirements", &rr)
            .expect("ResourceRequirements schema");

        let parsed: rusternetes_common::types::ResourceRequirements =
            serde_json::from_value(val).expect("ResourceRequirements deserialize");
        let limits = parsed.limits.expect("limits");
        let requests = parsed.requests.expect("requests");
        assert_eq!(limits.get("cpu").map(String::as_str), Some("500m"));
        assert_eq!(limits.get("memory").map(String::as_str), Some("128Mi"));
        assert_eq!(requests.get("cpu").map(String::as_str), Some("100m"));
        assert_eq!(requests.get("memory").map(String::as_str), Some("64Mi"));

        let claims = parsed.claims.expect("claims");
        assert_eq!(claims.len(), 1);
        assert_eq!(claims[0].name, "gpu-claim");
        assert_eq!(claims[0].request.as_deref(), Some("gpu-req"));

        let mut rfs = pb_str(1, "app");
        rfs.extend(pb_str(2, "limits.memory"));
        rfs.extend(pb_bytes(3, &pb_str(1, "1Mi")));
        let rfs_val = registry
            .decode_message("ResourceFieldSelector", &rfs)
            .expect("ResourceFieldSelector");
        assert_eq!(rfs_val["divisor"], "1Mi");
    }

    #[test]
    fn decodes_inline_local_object_reference_selectors_and_ephemeral_container() {
        let registry = ProtoRegistry::new();

        let mut cm_sel = pb_bytes(1, &pb_str(1, "my-cm"));
        cm_sel.extend(pb_str(2, "cfg-key"));
        cm_sel.extend(pb_varint(3, 1));
        let cm_val = registry
            .decode_message("ConfigMapKeySelector", &cm_sel)
            .expect("ConfigMapKeySelector");
        let parsed_cm: rusternetes_common::resources::ConfigMapKeySelector =
            serde_json::from_value(cm_val).expect("ConfigMapKeySelector deserialize");
        assert_eq!(parsed_cm.name, "my-cm");
        assert_eq!(parsed_cm.key, "cfg-key");
        assert_eq!(parsed_cm.optional, Some(true));

        let mut sec_sel = pb_bytes(1, &pb_str(1, "my-sec"));
        sec_sel.extend(pb_str(2, "sec-key"));
        sec_sel.extend(pb_varint(3, 0));
        let sec_val = registry
            .decode_message("SecretKeySelector", &sec_sel)
            .expect("SecretKeySelector");
        let parsed_sec: rusternetes_common::resources::SecretKeySelector =
            serde_json::from_value(sec_val).expect("SecretKeySelector deserialize");
        assert_eq!(parsed_sec.name, "my-sec");
        assert_eq!(parsed_sec.key, "sec-key");
        assert_eq!(parsed_sec.optional, Some(false));

        let mut env_from = pb_str(1, "APP_");
        env_from.extend(pb_bytes(2, &pb_bytes(1, &pb_str(1, "env-cm"))));
        env_from.extend(pb_bytes(3, &pb_bytes(1, &pb_str(1, "env-sec"))));
        let env_from_val = registry
            .decode_message("EnvFromSource", &env_from)
            .expect("EnvFromSource");
        let parsed_ef: rusternetes_common::resources::EnvFromSource =
            serde_json::from_value(env_from_val).expect("EnvFromSource deserialize");
        assert_eq!(parsed_ef.prefix.as_deref(), Some("APP_"));
        assert_eq!(parsed_ef.config_map_ref.unwrap().name, "env-cm");
        assert_eq!(parsed_ef.secret_ref.unwrap().name, "env-sec");

        let mut ec_common = pb_str(1, "debugger");
        ec_common.extend(pb_str(2, "busybox:latest"));
        let mut ec = pb_bytes(1, &ec_common);
        ec.extend(pb_str(2, "app"));
        let ec_val = registry
            .decode_message("EphemeralContainer", &ec)
            .expect("EphemeralContainer");
        let parsed_ec: rusternetes_common::resources::EphemeralContainer =
            serde_json::from_value(ec_val).expect("EphemeralContainer deserialize");
        assert_eq!(parsed_ec.name, "debugger");
        assert_eq!(parsed_ec.image, "busybox:latest");
        assert_eq!(parsed_ec.target_container_name.as_deref(), Some("app"));
    }

    #[test]
    fn decodes_owner_reference_field_numbers() {
        let registry = ProtoRegistry::new();

        // OwnerReference in meta/v1/generated.proto:
        // 1 => kind, 3 => name, 4 => uid, 5 => apiVersion, 6 => controller, 7 => blockOwnerDeletion
        let mut owner = pb_str(1, "ReplicaSet");
        owner.extend(pb_str(3, "web-7d8f"));
        owner.extend(pb_str(4, "1111-2222"));
        owner.extend(pb_str(5, "apps/v1"));
        owner.extend(pb_varint(6, 1));
        owner.extend(pb_varint(7, 1));

        let val = registry
            .decode_message("OwnerReference", &owner)
            .expect("OwnerReference");
        let parsed: rusternetes_common::types::OwnerReference =
            serde_json::from_value(val).expect("OwnerReference deserialize");

        assert_eq!(parsed.kind, "ReplicaSet");
        assert_eq!(parsed.name, "web-7d8f");
        assert_eq!(parsed.uid, "1111-2222");
        assert_eq!(parsed.api_version, "apps/v1");
        assert_eq!(parsed.controller, Some(true));
        assert_eq!(parsed.block_owner_deletion, Some(true));
    }

    #[test]
    fn decodes_cluster_role_and_cluster_role_binding() {
        let registry = ProtoRegistry::new();

        let meta = pb_str(1, "conformance-role");
        let mut rule = pb_str(1, "get");
        rule.extend(pb_str(1, "list"));
        rule.extend(pb_str(2, ""));
        rule.extend(pb_str(3, "pods"));
        let mut raw_cr = pb_bytes(1, &meta);
        raw_cr.extend(pb_bytes(2, &rule));

        let cr_env = pb_envelope("rbac.authorization.k8s.io/v1", "ClusterRole", Some(&raw_cr));
        let cr_json = registry
            .decode_k8s_resource(&cr_env)
            .expect("ClusterRole decode");
        let cr: rusternetes_common::resources::ClusterRole =
            serde_json::from_slice(&cr_json).expect("ClusterRole deserialize");

        assert_eq!(cr.metadata.name, "conformance-role");
        assert_eq!(cr.rules.len(), 1);
        assert_eq!(cr.rules[0].verbs, vec!["get", "list"]);
        assert_eq!(cr.rules[0].api_groups, Some(vec!["".to_string()]));
        assert_eq!(cr.rules[0].resources, Some(vec!["pods".to_string()]));

        let crb_meta = pb_str(1, "conformance-binding");
        let mut subject = pb_str(1, "ServiceAccount");
        subject.extend(pb_str(2, ""));
        subject.extend(pb_str(3, "conformance-sa"));
        subject.extend(pb_str(4, "conformance"));

        let mut role_ref = pb_str(1, "rbac.authorization.k8s.io");
        role_ref.extend(pb_str(2, "ClusterRole"));
        role_ref.extend(pb_str(3, "conformance-role"));

        let mut raw_crb = pb_bytes(1, &crb_meta);
        raw_crb.extend(pb_bytes(2, &subject));
        raw_crb.extend(pb_bytes(3, &role_ref));

        let crb_env = pb_envelope(
            "rbac.authorization.k8s.io/v1",
            "ClusterRoleBinding",
            Some(&raw_crb),
        );
        let crb_json = registry
            .decode_k8s_resource(&crb_env)
            .expect("ClusterRoleBinding decode");
        let crb: rusternetes_common::resources::ClusterRoleBinding =
            serde_json::from_slice(&crb_json).expect("ClusterRoleBinding deserialize");

        assert_eq!(crb.metadata.name, "conformance-binding");
        assert_eq!(crb.subjects.len(), 1);
        assert_eq!(crb.subjects[0].kind, "ServiceAccount");
        assert_eq!(crb.subjects[0].api_group, None);
        assert_eq!(crb.subjects[0].name, "conformance-sa");
        assert_eq!(crb.subjects[0].namespace.as_deref(), Some("conformance"));
        assert_eq!(crb.role_ref.api_group, "rbac.authorization.k8s.io");
        assert_eq!(crb.role_ref.kind, "ClusterRole");
        assert_eq!(crb.role_ref.name, "conformance-role");
    }

    #[test]
    fn decodes_cross_group_kinds_and_empty_bodies_and_floats() {
        let registry = ProtoRegistry::new();

        let ssr_env = pb_envelope("authentication.k8s.io/v1", "SelfSubjectReview", None);
        let ssr_json = registry
            .decode_k8s_resource(&ssr_env)
            .expect("empty SelfSubjectReview");
        let ssr: rusternetes_common::resources::SelfSubjectReview =
            serde_json::from_slice(&ssr_json).expect("SelfSubjectReview deserialize");
        assert_eq!(ssr.kind, "SelfSubjectReview");

        let del_env = pb_envelope("meta.k8s.io/v1", "DeleteOptions", Some(&[]));
        let del_json = registry
            .decode_k8s_resource(&del_env)
            .expect("empty DeleteOptions");
        let del_val: Value = serde_json::from_slice(&del_json).unwrap();
        assert_eq!(del_val["kind"], "DeleteOptions");

        let mut core_ev = pb_bytes(1, &pb_str(1, "ev-1"));
        core_ev.extend(pb_str(3, "Scheduled"));
        core_ev.extend(pb_str(4, "Successfully assigned"));
        let core_ev_json = registry
            .decode_k8s_resource(&pb_envelope("v1", "Event", Some(&core_ev)))
            .expect("v1/Event");
        let core_ev_val: Value = serde_json::from_slice(&core_ev_json).unwrap();
        assert_eq!(core_ev_val["reason"], "Scheduled");
        assert_eq!(core_ev_val["message"], "Successfully assigned");

        let mut events_v1_ev = pb_bytes(1, &pb_str(1, "ev-2"));
        events_v1_ev.extend(pb_str(4, "default-scheduler"));
        events_v1_ev.extend(pb_str(7, "Scheduled"));
        events_v1_ev.extend(pb_str(10, "Assigned pod"));
        let events_v1_json = registry
            .decode_k8s_resource(&pb_envelope(
                "events.k8s.io/v1",
                "Event",
                Some(&events_v1_ev),
            ))
            .expect("events.k8s.io/v1/Event");
        let events_v1_val: Value = serde_json::from_slice(&events_v1_json).unwrap();
        assert_eq!(events_v1_val["reportingController"], "default-scheduler");
        assert_eq!(events_v1_val["reason"], "Scheduled");
        assert_eq!(events_v1_val["note"], "Assigned pod");

        let mut vrule = pb_str(1, "self >= 0");
        vrule.extend(pb_str(2, "must be non-negative"));
        vrule.extend(pb_str(3, "'got ' + string(self)"));
        vrule.extend(pb_str(4, "FieldValueInvalid"));
        vrule.extend(pb_str(5, ".spec.count"));
        vrule.extend(pb_varint(6, 1));

        let mut schema_props = pb_str(2, "https://json-schema.org/draft/2020-12/schema");
        schema_props.extend(pb_str(3, "#/$defs/item"));
        schema_props.extend(pb_str(5, "number"));
        schema_props.extend(pb_f64(9, 100.5));
        schema_props.extend(pb_f64(11, 0.25));
        schema_props.extend(pb_f32(19, 0.5));
        schema_props.extend(pb_bytes(44, &vrule));

        let sp_val = registry
            .decode_message("JSONSchemaProps", &schema_props)
            .expect("JSONSchemaProps");
        assert_eq!(
            sp_val["$schema"],
            "https://json-schema.org/draft/2020-12/schema"
        );
        assert_eq!(sp_val["$ref"], "#/$defs/item");
        assert_eq!(sp_val["maximum"], 100.5);
        assert_eq!(sp_val["minimum"], 0.25);
        assert_eq!(sp_val["multipleOf"], 0.5);
        assert_eq!(
            sp_val["x-kubernetes-validations"][0]["messageExpression"],
            "'got ' + string(self)"
        );
        assert_eq!(
            sp_val["x-kubernetes-validations"][0]["reason"],
            "FieldValueInvalid"
        );
        assert_eq!(
            sp_val["x-kubernetes-validations"][0]["fieldPath"],
            ".spec.count"
        );
        assert_eq!(
            sp_val["x-kubernetes-validations"][0]["optionalOldSelf"],
            true
        );

        let fields_v1_raw = pb_bytes(1, br#"{"f:metadata":{"f:labels":{}}}"#);
        let mut mfe = pb_str(1, "kubectl");
        mfe.extend(pb_str(2, "Update"));
        mfe.extend(pb_str(3, "v1"));
        mfe.extend(pb_bytes(7, &fields_v1_raw));
        let mfe_val = registry
            .decode_message("ManagedFieldsEntry", &mfe)
            .expect("ManagedFieldsEntry");
        assert_eq!(mfe_val["fieldsV1"], json!({"f:metadata": {"f:labels": {}}}));
    }

    #[test]
    fn decodes_updated_v1_37_field_numbers_across_workloads_services_nodes_and_crds() {
        let registry = ProtoRegistry::new();

        let mut dep_status = pb_varint(4, 3);
        dep_status.extend(pb_varint(5, 1));
        dep_status.extend(pb_varint(9, 2));
        let ds_val = registry
            .decode_message("DeploymentStatus", &dep_status)
            .unwrap();
        assert_eq!(ds_val["availableReplicas"], 3);
        assert_eq!(ds_val["unavailableReplicas"], 1);
        assert_eq!(ds_val["terminatingReplicas"], 2);

        let mut cond = pb_str(1, "Available");
        cond.extend(pb_str(2, "True"));
        let mut sts_status = pb_varint(9, 4);
        sts_status.extend(pb_bytes(10, &cond));
        sts_status.extend(pb_varint(11, 5));
        let sts_val = registry
            .decode_message("StatefulSetStatus", &sts_status)
            .unwrap();
        assert_eq!(sts_val["collisionCount"], 4);
        assert_eq!(sts_val["conditions"][0]["type"], "Available");
        assert_eq!(sts_val["availableReplicas"], 5);

        let ds_spec = pb_varint(6, 10);
        let dss_val = registry.decode_message("DaemonSetSpec", &ds_spec).unwrap();
        assert_eq!(dss_val["revisionHistoryLimit"], 10);

        let mut sp = pb_varint(3, 8443);
        sp.extend(pb_str(6, "kubernetes.io/h2c"));
        let mut svc_spec = pb_bytes(1, &sp);
        svc_spec.extend(pb_str(17, "PreferDualStack"));
        svc_spec.extend(pb_str(18, "10.96.0.10"));
        svc_spec.extend(pb_str(19, "IPv4"));
        svc_spec.extend(pb_varint(20, 1));
        svc_spec.extend(pb_str(21, "metallb"));
        svc_spec.extend(pb_str(22, "Local"));
        let svc_val = registry.decode_message("ServiceSpec", &svc_spec).unwrap();
        let parsed_svc: rusternetes_common::resources::ServiceSpec =
            serde_json::from_value(svc_val).expect("ServiceSpec deserialize");
        assert_eq!(
            parsed_svc.ports[0].app_protocol.as_deref(),
            Some("kubernetes.io/h2c")
        );
        assert_eq!(parsed_svc.cluster_ips, Some(vec!["10.96.0.10".to_string()]));
        assert_eq!(parsed_svc.allocate_load_balancer_node_ports, Some(true));
        assert_eq!(parsed_svc.load_balancer_class.as_deref(), Some("metallb"));

        let mut job_spec = pb_bytes(11, &[]);
        job_spec.extend(pb_varint(12, 2));
        job_spec.extend(pb_varint(13, 5));
        job_spec.extend(pb_str(14, "TerminatingOrFailed"));
        job_spec.extend(pb_str(15, "kubernetes.io/job-controller"));
        job_spec.extend(pb_bytes(16, &[]));
        let js_val = registry.decode_message("JobSpec", &job_spec).unwrap();
        assert_eq!(js_val["backoffLimitPerIndex"], 2);
        assert_eq!(js_val["maxFailedIndexes"], 5);
        assert_eq!(js_val["podReplacementPolicy"], "TerminatingOrFailed");
        assert_eq!(js_val["managedBy"], "kubernetes.io/job-controller");

        let mut ns = pb_quantity_map_entry(1, "cpu", "4");
        ns.extend(pb_bytes(6, &pb_bytes(1, &pb_varint(1, 10250))));
        ns.extend(pb_bytes(13, &pb_varint(1, 1)));
        ns.extend(pb_str(14, "SidecarContainers"));
        let ns_val = registry.decode_message("NodeStatus", &ns).unwrap();
        assert_eq!(ns_val["declaredFeatures"], json!(["SidecarContainers"]));
        let parsed_ns: rusternetes_common::resources::NodeStatus =
            serde_json::from_value(ns_val).expect("NodeStatus deserialize");
        assert_eq!(
            parsed_ns.capacity.unwrap().get("cpu").map(String::as_str),
            Some("4")
        );
        assert_eq!(
            parsed_ns
                .daemon_endpoints
                .unwrap()
                .kubelet_endpoint
                .unwrap()
                .port,
            10250
        );
        assert_eq!(
            parsed_ns.features.unwrap().supplemental_groups_policy,
            Some(true)
        );

        let mut subset = pb_bytes(1, &pb_str(1, "10.244.0.5"));
        let mut ep_port = pb_str(1, "https");
        ep_port.extend(pb_varint(2, 6443));
        ep_port.extend(pb_str(3, "TCP"));
        subset.extend(pb_bytes(3, &ep_port));
        let sub_val = registry.decode_message("EndpointSubset", &subset).unwrap();
        let parsed_sub: rusternetes_common::resources::EndpointSubset =
            serde_json::from_value(sub_val).expect("EndpointSubset deserialize");
        assert_eq!(parsed_sub.addresses.unwrap()[0].ip, "10.244.0.5");
        assert_eq!(parsed_sub.ports.unwrap()[0].port, 6443);

        let mut svc_ref = pb_str(1, "webhook-ns");
        svc_ref.extend(pb_str(2, "webhook-svc"));
        svc_ref.extend(pb_str(3, "/convert"));
        svc_ref.extend(pb_varint(4, 443));
        let mut wh_client = pb_bytes(1, &svc_ref);
        wh_client.extend(pb_bytes(2, b"ca-bytes"));
        let mut wh_conv = pb_bytes(2, &wh_client);
        wh_conv.extend(pb_str(3, "v1"));
        let wh_val = registry
            .decode_message("WebhookConversion", &wh_conv)
            .unwrap();
        let parsed_wh: rusternetes_common::resources::WebhookConversion =
            serde_json::from_value(wh_val).expect("WebhookConversion deserialize");
        assert_eq!(parsed_wh.conversion_review_versions, vec!["v1"]);
        assert_eq!(parsed_wh.client_config.service.unwrap().name, "webhook-svc");
    }

    #[test]
    fn decodes_extra_value_maps_as_string_arrays_across_auth_and_certificates() {
        let registry = ProtoRegistry::new();

        // authentication/v1 TokenReview: status (field 3) -> user (field 2, UserInfo) -> extra (field 4)
        let mut user_info = pb_str(1, "system:node:node-1");
        user_info.extend(pb_extra_map_entry(4, "scopes", &["read", "write"]));
        user_info.extend(pb_extra_map_entry(4, "empty", &[]));
        let mut tr_status = pb_varint(1, 1);
        tr_status.extend(pb_bytes(2, &user_info));
        let mut tr_raw = pb_bytes(2, &pb_str(1, "jwt-token"));
        tr_raw.extend(pb_bytes(3, &tr_status));
        let tr_bytes = registry
            .decode_k8s_resource(&pb_envelope(
                "authentication.k8s.io/v1",
                "TokenReview",
                Some(&tr_raw),
            ))
            .expect("TokenReview decode");
        let tr_val: Value = serde_json::from_slice(&tr_bytes).unwrap();
        assert_eq!(
            tr_val["status"]["user"]["extra"]["scopes"],
            json!(["read", "write"])
        );
        assert_eq!(tr_val["status"]["user"]["extra"]["empty"], json!([]));
        let tr: rusternetes_common::resources::TokenReview =
            serde_json::from_slice(&tr_bytes).expect("TokenReview deserialize");
        assert_eq!(
            tr.status.unwrap().user.unwrap().extra.unwrap()["scopes"],
            vec!["read".to_string(), "write".to_string()]
        );

        // authorization/v1 SubjectAccessReview: spec (field 2) -> extra (field 5)
        let mut sar_spec = pb_str(3, "jane");
        sar_spec.extend(pb_extra_map_entry(
            5,
            "authentication.kubernetes.io/pod-name",
            &["web-0"],
        ));
        let sar_raw = pb_bytes(2, &sar_spec);
        let sar_bytes = registry
            .decode_k8s_resource(&pb_envelope(
                "authorization.k8s.io/v1",
                "SubjectAccessReview",
                Some(&sar_raw),
            ))
            .expect("SubjectAccessReview decode");
        let sar: rusternetes_common::resources::SubjectAccessReview =
            serde_json::from_slice(&sar_bytes).expect("SubjectAccessReview deserialize");
        assert_eq!(
            sar.spec.extra.unwrap()["authentication.kubernetes.io/pod-name"],
            vec!["web-0".to_string()]
        );

        // certificates/v1 CertificateSigningRequest: spec (field 2) -> extra (field 6)
        let mut csr_spec = pb_bytes(1, b"CSR-PEM");
        csr_spec.extend(pb_str(2, "kubernetes.io/kubelet-serving"));
        csr_spec.extend(pb_str(3, "digital signature"));
        csr_spec.extend(pb_extra_map_entry(6, "tenant", &["edge-a", "edge-b"]));
        let mut csr_raw = pb_bytes(1, &pb_str(1, "node-csr"));
        csr_raw.extend(pb_bytes(2, &csr_spec));
        let csr_bytes = registry
            .decode_k8s_resource(&pb_envelope(
                "certificates.k8s.io/v1",
                "CertificateSigningRequest",
                Some(&csr_raw),
            ))
            .expect("CertificateSigningRequest decode");
        let csr: rusternetes_common::resources::CertificateSigningRequest =
            serde_json::from_slice(&csr_bytes).expect("CertificateSigningRequest deserialize");
        assert_eq!(
            csr.spec.extra.unwrap()["tenant"],
            vec!["edge-a".to_string(), "edge-b".to_string()]
        );
    }

    #[test]
    fn decodes_all_newly_covered_top_level_api_kinds_and_disambiguates_collisions() {
        let registry = ProtoRegistry::new();

        // 1. HorizontalPodAutoscaler autoscaling/v1 vs autoscaling/v2
        let mut scale_ref = pb_str(1, "Deployment");
        scale_ref.extend(pb_str(2, "web"));
        scale_ref.extend(pb_str(3, "apps/v1"));
        let mut hpa_v1_spec = pb_bytes(1, &scale_ref);
        hpa_v1_spec.extend(pb_varint(3, 10));
        hpa_v1_spec.extend(pb_varint(4, 75));
        let mut hpa_v1_raw = pb_bytes(1, &pb_str(1, "hpa-v1"));
        hpa_v1_raw.extend(pb_bytes(2, &hpa_v1_spec));
        let hpa_v1_val: Value = serde_json::from_slice(
            &registry
                .decode_k8s_resource(&pb_envelope(
                    "autoscaling/v1",
                    "HorizontalPodAutoscaler",
                    Some(&hpa_v1_raw),
                ))
                .expect("autoscaling/v1 HPA"),
        )
        .unwrap();
        assert_eq!(hpa_v1_val["spec"]["targetCPUUtilizationPercentage"], 75);

        let mut res_metric = pb_str(1, "cpu");
        let mut metric_target = pb_str(1, "Utilization");
        metric_target.extend(pb_varint(4, 80));
        res_metric.extend(pb_bytes(2, &metric_target));
        let mut metric_spec = pb_str(1, "Resource");
        metric_spec.extend(pb_bytes(4, &res_metric));
        let mut hpa_v2_spec = pb_bytes(1, &scale_ref);
        hpa_v2_spec.extend(pb_varint(3, 10));
        hpa_v2_spec.extend(pb_bytes(4, &metric_spec));
        let mut hpa_v2_raw = pb_bytes(1, &pb_str(1, "hpa-v2"));
        hpa_v2_raw.extend(pb_bytes(2, &hpa_v2_spec));
        let hpa_v2: rusternetes_common::resources::HorizontalPodAutoscaler =
            serde_json::from_slice(
                &registry
                    .decode_k8s_resource(&pb_envelope(
                        "autoscaling/v2",
                        "HorizontalPodAutoscaler",
                        Some(&hpa_v2_raw),
                    ))
                    .expect("autoscaling/v2 HPA"),
            )
            .expect("HPA v2 deserialize");
        assert_eq!(hpa_v2.spec.max_replicas, 10);
        assert_eq!(
            hpa_v2.spec.metrics.unwrap()[0]
                .resource
                .as_ref()
                .unwrap()
                .target
                .average_utilization,
            Some(80)
        );

        // 2. ValidatingWebhookConfiguration (Go rename Webhooks -> webhooks + inline Rule)
        let mut rule = pb_str(1, "");
        rule.extend(pb_str(2, "v1"));
        rule.extend(pb_str(3, "pods"));
        let mut rule_with_ops = pb_str(1, "CREATE");
        rule_with_ops.extend(pb_bytes(2, &rule));
        let mut wh_client = pb_str(3, "https://webhook.example/validate");
        wh_client.extend(pb_bytes(2, b"CA"));
        let mut vwh = pb_str(1, "pod-check.example.com");
        vwh.extend(pb_bytes(2, &wh_client));
        vwh.extend(pb_bytes(3, &rule_with_ops));
        vwh.extend(pb_str(6, "None"));
        vwh.extend(pb_str(8, "v1"));
        let mut vwc_raw = pb_bytes(1, &pb_str(1, "vwc-1"));
        vwc_raw.extend(pb_bytes(2, &vwh));
        let vwc: rusternetes_common::resources::ValidatingWebhookConfiguration =
            serde_json::from_slice(
                &registry
                    .decode_k8s_resource(&pb_envelope(
                        "admissionregistration.k8s.io/v1",
                        "ValidatingWebhookConfiguration",
                        Some(&vwc_raw),
                    ))
                    .expect("ValidatingWebhookConfiguration"),
            )
            .expect("ValidatingWebhookConfiguration deserialize");
        let rules = &vwc.webhooks.unwrap()[0].rules;
        assert_eq!(rules[0].rule.api_groups, vec!["".to_string()]);
        assert_eq!(rules[0].rule.resources, vec!["pods".to_string()]);

        // 3. StorageVersionMigration (metav1.GroupResource: 1=group, 2=resource; core group="" omitted cleanly)
        let mut gr = pb_str(1, "");
        gr.extend(pb_str(2, "secrets"));
        let mut svm_raw = pb_bytes(1, &pb_str(1, "migrate-secrets"));
        svm_raw.extend(pb_bytes(2, &pb_bytes(1, &gr)));
        let svm: rusternetes_common::resources::StorageVersionMigration = serde_json::from_slice(
            &registry
                .decode_k8s_resource(&pb_envelope(
                    "storagemigration.k8s.io/v1",
                    "StorageVersionMigration",
                    Some(&svm_raw),
                ))
                .expect("StorageVersionMigration"),
        )
        .expect("StorageVersionMigration deserialize");
        assert_eq!(svm.spec.resource.group, "");
        assert_eq!(svm.spec.resource.resource, "secrets");

        // 4. PodCertificateRequest (v1 & v1beta1) and ClusterTrustBundle
        let mut pcr_v1b1_spec = pb_str(1, "example.com/signer");
        pcr_v1b1_spec.extend(pb_str(2, "pod-a"));
        pcr_v1b1_spec.extend(pb_bytes(9, b"pkix"));
        pcr_v1b1_spec.extend(pb_bytes(10, b"pop"));
        let mut pcr_raw = pb_bytes(1, &pb_str(1, "pcr-1"));
        pcr_raw.extend(pb_bytes(2, &pcr_v1b1_spec));
        let pcr: rusternetes_common::resources::PodCertificateRequest = serde_json::from_slice(
            &registry
                .decode_k8s_resource(&pb_envelope(
                    "certificates.k8s.io/v1beta1",
                    "PodCertificateRequest",
                    Some(&pcr_raw),
                ))
                .expect("PodCertificateRequest v1beta1"),
        )
        .expect("PodCertificateRequest deserialize");
        assert_eq!(pcr.spec.pkix_public_key, "cGtpeA==");
        assert_eq!(pcr.spec.proof_of_possession, "cG9w");

        let mut ctb_spec = pb_str(1, "example.com/signer");
        ctb_spec.extend(pb_str(2, "-----BEGIN CERTIFICATE-----\n"));
        let mut ctb_raw = pb_bytes(1, &pb_str(1, "ctb-1"));
        ctb_raw.extend(pb_bytes(2, &ctb_spec));
        let ctb: rusternetes_common::resources::ClusterTrustBundle = serde_json::from_slice(
            &registry
                .decode_k8s_resource(&pb_envelope(
                    "certificates.k8s.io/v1",
                    "ClusterTrustBundle",
                    Some(&ctb_raw),
                ))
                .expect("ClusterTrustBundle"),
        )
        .expect("ClusterTrustBundle deserialize");
        assert_eq!(ctb.spec.signer_name.as_deref(), Some("example.com/signer"));

        // 5. ControllerRevision with RawExtension JSON data
        let mut crev_raw = pb_bytes(1, &pb_str(1, "rev-1"));
        crev_raw.extend(pb_bytes(2, &pb_bytes(1, br#"{"spec":{"replicas":2}}"#)));
        crev_raw.extend(pb_varint(3, 7));
        let crev: rusternetes_common::resources::ControllerRevision = serde_json::from_slice(
            &registry
                .decode_k8s_resource(&pb_envelope(
                    "apps/v1",
                    "ControllerRevision",
                    Some(&crev_raw),
                ))
                .expect("ControllerRevision"),
        )
        .expect("ControllerRevision deserialize");
        assert_eq!(crev.revision, 7);
        assert_eq!(crev.data.unwrap()["spec"]["replicas"], 2);

        // 6. CSIDriver (storage/v1.TokenRequest nested) vs authentication/v1.TokenRequest top-level
        let mut csi_tr = pb_str(1, "sts.amazonaws.com");
        csi_tr.extend(pb_varint(2, 3600));
        let mut csi_spec = pb_varint(1, 1);
        csi_spec.extend(pb_bytes(6, &csi_tr));
        let mut csi_raw = pb_bytes(1, &pb_str(1, "ebs.csi.aws.com"));
        csi_raw.extend(pb_bytes(2, &csi_spec));
        let csi: rusternetes_common::resources::CSIDriver = serde_json::from_slice(
            &registry
                .decode_k8s_resource(&pb_envelope(
                    "storage.k8s.io/v1",
                    "CSIDriver",
                    Some(&csi_raw),
                ))
                .expect("CSIDriver"),
        )
        .expect("CSIDriver deserialize");
        assert_eq!(
            csi.spec.token_requests.unwrap()[0].audience,
            "sts.amazonaws.com"
        );

        let mut bound_ref = pb_str(1, "Pod");
        bound_ref.extend(pb_str(3, "pod-1"));
        bound_ref.extend(pb_str(4, "uid-123"));
        let mut trq_spec = pb_str(1, "api");
        trq_spec.extend(pb_varint(4, 600));
        trq_spec.extend(pb_bytes(3, &bound_ref));
        let mut trq_raw = pb_bytes(1, &pb_str(1, "default"));
        trq_raw.extend(pb_bytes(2, &trq_spec));
        let trq: rusternetes_common::resources::TokenRequest = serde_json::from_slice(
            &registry
                .decode_k8s_resource(&pb_envelope(
                    "authentication.k8s.io/v1",
                    "TokenRequest",
                    Some(&trq_raw),
                ))
                .expect("authentication/v1 TokenRequest"),
        )
        .expect("TokenRequest deserialize");
        assert_eq!(trq.spec.audiences, vec!["api".to_string()]);
        assert_eq!(
            trq.spec.bound_object_ref.unwrap().uid.as_deref(),
            Some("uid-123")
        );

        // 7. Ingress (inline IngressRuleValue) & IngressClass (aPIGroup -> apiGroup)
        let mut ic_params = pb_str(1, "k8s.example.com");
        ic_params.extend(pb_str(2, "IngressParameters"));
        ic_params.extend(pb_str(3, "external-lb"));
        let mut ic_spec = pb_str(1, "example.com/ingress-controller");
        ic_spec.extend(pb_bytes(2, &ic_params));
        let mut ic_raw = pb_bytes(1, &pb_str(1, "external"));
        ic_raw.extend(pb_bytes(2, &ic_spec));
        let ic: rusternetes_common::resources::IngressClass = serde_json::from_slice(
            &registry
                .decode_k8s_resource(&pb_envelope(
                    "networking.k8s.io/v1",
                    "IngressClass",
                    Some(&ic_raw),
                ))
                .expect("IngressClass"),
        )
        .expect("IngressClass deserialize");
        assert_eq!(
            ic.spec.unwrap().parameters.unwrap().api_group.as_deref(),
            Some("k8s.example.com")
        );

        // 8. Every registered top-level (apiVersion, Kind) decodes a k8s\0 envelope cleanly
        for &(api_version, kind, _) in GVK_SCHEMAS {
            let env = pb_envelope(api_version, kind, Some(&[]));
            let decoded_bytes = registry
                .decode_k8s_resource(&env)
                .unwrap_or_else(|| panic!("failed to decode envelope for {api_version} {kind}"));
            let val: Value = serde_json::from_slice(&decoded_bytes).unwrap();
            assert_eq!(val["apiVersion"], api_version);
            assert_eq!(val["kind"], kind);
        }
    }
}
