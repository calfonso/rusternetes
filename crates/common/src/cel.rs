// CEL (Common Expression Language) evaluation engine
//
// This module provides CEL expression evaluation for ValidatingAdmissionPolicy

use anyhow::{anyhow, Result};
use cel::{
    objects::{Key, Map},
    Context, Program, Value,
};
use serde_json;
use std::collections::HashMap;
use std::sync::Arc;

/// CELEvaluator evaluates CEL expressions with given context
pub struct CELEvaluator {
    // Cache compiled programs for performance
    program_cache: HashMap<String, Program>,
}

impl CELEvaluator {
    /// Create a new CEL evaluator
    pub fn new() -> Self {
        Self {
            program_cache: HashMap::new(),
        }
    }

    fn get_or_compile(&mut self, expression: &str) -> Result<&Program> {
        if !self.program_cache.contains_key(expression) {
            let normalized = normalize_k8s_cel_expression(expression);
            let prog = if normalized != expression {
                Program::compile(&normalized).or_else(|_| Program::compile(expression))
            } else {
                Program::compile(expression)
            }
            .map_err(|e| anyhow!("Failed to compile CEL expression '{}': {}", expression, e))?;

            self.program_cache.insert(expression.to_string(), prog);
        }

        Ok(self.program_cache.get(expression).unwrap())
    }

    fn build_cel_context(context: &CELContext) -> Context<'static, 'static> {
        let mut cel_context = Context::default();

        let _ = cel_context.add_function("escapeJsonPatchKey", |s: Arc<String>| {
            s.replace('~', "~0").replace('/', "~1")
        });

        for (key, value) in &context.variables {
            let _ = cel_context.add_variable(key.clone(), value.clone());
        }

        cel_context
    }

    /// Evaluate a CEL expression with the given context
    ///
    /// # Arguments
    /// * `expression` - The CEL expression to evaluate
    /// * `context` - Variables to make available in the CEL environment
    ///
    /// # Returns
    /// The result of the evaluation as a boolean, or an error
    pub fn evaluate(&mut self, expression: &str, context: &CELContext) -> Result<bool> {
        let program = self.get_or_compile(expression)?;
        let cel_context = Self::build_cel_context(context);

        let result = program
            .execute(&cel_context)
            .map_err(|e| anyhow!("Failed to execute CEL expression '{}': {}", expression, e))?;

        match result {
            Value::Bool(b) => Ok(b),
            _ => Err(anyhow!(
                "CEL expression did not return a boolean: {:?}",
                result
            )),
        }
    }

    /// Evaluate a CEL expression that returns a string (for messages, audit annotations, etc.)
    pub fn evaluate_string(&mut self, expression: &str, context: &CELContext) -> Result<String> {
        let program = self.get_or_compile(expression)?;
        let cel_context = Self::build_cel_context(context);

        let result = program
            .execute(&cel_context)
            .map_err(|e| anyhow!("Failed to execute CEL expression '{}': {}", expression, e))?;

        match result {
            Value::String(s) => Ok(s.to_string()),
            Value::Int(i) => Ok(i.to_string()),
            Value::UInt(u) => Ok(u.to_string()),
            Value::Float(f) => Ok(f.to_string()),
            Value::Bool(b) => Ok(b.to_string()),
            _ => Ok(format!("{:?}", result)),
        }
    }

    /// Evaluate a CEL expression and return the raw Value (for VAP variables)
    pub fn evaluate_to_value(&mut self, expression: &str, context: &CELContext) -> Result<Value> {
        let program = self.get_or_compile(expression)?;
        let cel_context = Self::build_cel_context(context);

        program
            .execute(&cel_context)
            .map_err(|e| anyhow!("Failed to execute CEL expression '{}': {}", expression, e))
    }

    /// Evaluate a CEL expression and convert the result to serde_json::Value
    /// (used by MutatingAdmissionPolicy ApplyConfiguration and JSONPatch mutations).
    pub fn evaluate_to_json(
        &mut self,
        expression: &str,
        context: &CELContext,
    ) -> Result<serde_json::Value> {
        let value = self.evaluate_to_value(expression, context)?;
        cel_value_to_json(&value)
    }

    /// Type-check a CEL expression without executing it
    pub fn type_check(&mut self, expression: &str) -> Result<()> {
        Program::compile(expression)
            .map_err(|e| anyhow!("Failed to compile CEL expression '{}': {}", expression, e))?;
        Ok(())
    }
}

impl Default for CELEvaluator {
    fn default() -> Self {
        Self::new()
    }
}

/// CELContext holds variables available to CEL expressions
#[derive(Debug, Clone)]
pub struct CELContext {
    pub variables: HashMap<String, Value>,
}

impl CELContext {
    /// Create a new empty CEL context
    pub fn new() -> Self {
        Self {
            variables: HashMap::new(),
        }
    }

    /// Create a CEL context for admission control
    ///
    /// Provides standard variables:
    /// - `object`: The object being created/updated/deleted
    /// - `oldObject`: The existing object (for UPDATE operations)
    /// - `request`: The admission request
    /// - `params`: Parameters from the binding
    pub fn for_admission(
        object: &serde_json::Value,
        old_object: Option<&serde_json::Value>,
        params: Option<&serde_json::Value>,
    ) -> Result<Self> {
        let mut context = Self::new();

        // Add object
        context.add_json_variable("object", object)?;

        // Add oldObject if present
        if let Some(old) = old_object {
            context.add_json_variable("oldObject", old)?;
        }

        // Add params if present
        if let Some(p) = params {
            context.add_json_variable("params", p)?;
        }

        // Add request metadata (simplified for now)
        let request = serde_json::json!({
            "operation": "CREATE", // This should be dynamic
            "userInfo": {},
            "namespace": "",
        });
        context.add_json_variable("request", &request)?;

        Ok(context)
    }

    /// Add a variable to the context
    pub fn add_variable(&mut self, name: String, value: Value) {
        self.variables.insert(name, value);
    }

    /// Add a JSON value as a variable (converts to CEL Value)
    pub fn add_json_variable(&mut self, name: &str, value: &serde_json::Value) -> Result<()> {
        let cel_value = json_to_cel_value(value)?;
        self.variables.insert(name.to_string(), cel_value);
        Ok(())
    }
}

impl Default for CELContext {
    fn default() -> Self {
        Self::new()
    }
}

/// Convert a serde_json::Value to a CEL Value
fn json_to_cel_value(value: &serde_json::Value) -> Result<Value> {
    match value {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Bool(b) => Ok(Value::Bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::Int(i))
            } else if let Some(u) = n.as_u64() {
                Ok(Value::UInt(u))
            } else if let Some(f) = n.as_f64() {
                Ok(Value::Float(f))
            } else {
                Err(anyhow!("Invalid number: {}", n))
            }
        }
        serde_json::Value::String(s) => Ok(Value::String(std::sync::Arc::new(s.clone()))),
        serde_json::Value::Array(arr) => {
            let cel_values: Result<Vec<Value>> = arr.iter().map(json_to_cel_value).collect();
            Ok(Value::List(Arc::new(cel_values?)))
        }
        serde_json::Value::Object(obj) => {
            let mut map = HashMap::new();
            for (k, v) in obj {
                let key = Key::String(Arc::new(k.clone()));
                map.insert(key, json_to_cel_value(v)?);
            }
            Ok(Value::Map(Map { map: Arc::new(map) }))
        }
    }
}

/// Convert a CEL Value back to a serde_json::Value
pub fn cel_value_to_json(value: &Value) -> Result<serde_json::Value> {
    match value {
        Value::Null => Ok(serde_json::Value::Null),
        Value::Bool(b) => Ok(serde_json::Value::Bool(*b)),
        Value::Int(i) => Ok(serde_json::json!(i)),
        Value::UInt(u) => Ok(serde_json::json!(u)),
        Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .ok_or_else(|| anyhow!("Non-finite float in CEL value: {}", f)),
        Value::String(s) => Ok(serde_json::Value::String(s.as_ref().clone())),
        Value::Bytes(b) => {
            use base64::Engine;
            let encoded = base64::engine::general_purpose::STANDARD.encode(b.as_ref());
            Ok(serde_json::Value::String(encoded))
        }
        Value::List(items) => {
            let mut arr = Vec::with_capacity(items.len());
            for item in items.iter() {
                arr.push(cel_value_to_json(item)?);
            }
            Ok(serde_json::Value::Array(arr))
        }
        Value::Map(map) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in map.map.iter() {
                let key_str = match k {
                    Key::String(s) => s.as_ref().clone(),
                    Key::Int(i) => i.to_string(),
                    Key::Uint(u) => u.to_string(),
                    Key::Bool(b) => b.to_string(),
                };
                obj.insert(key_str, cel_value_to_json(v)?);
            }
            Ok(serde_json::Value::Object(obj))
        }
        other => Err(anyhow!(
            "Unsupported CEL value for JSON conversion: {:?}",
            other
        )),
    }
}

/// Normalize K8s MutatingAdmissionPolicy CEL struct constructor syntax
/// (e.g. `Object{metadata: Object.metadata{labels: {'a': 'b'}}}` or
/// `JSONPatch{op: 'add', path: '/a', value: 'b'}`) into standard CEL map literals.
pub fn normalize_k8s_cel_expression(expr: &str) -> String {
    #[derive(Clone, Copy)]
    enum Scope {
        Struct { expect_key: bool },
        Map,
        Bracket,
        Paren,
    }

    let chars: Vec<char> = expr.chars().collect();
    let len = chars.len();
    let mut out = String::with_capacity(expr.len() + 16);
    let mut stack: Vec<Scope> = Vec::new();
    let mut i = 0;

    while i < len {
        let ch = chars[i];

        // Pass // line comments through verbatim
        if ch == '/' && i + 1 < len && chars[i + 1] == '/' {
            while i < len && chars[i] != '\n' {
                out.push(chars[i]);
                i += 1;
            }
            continue;
        }

        // Pass string literals through verbatim
        if ch == '\'' || ch == '"' {
            let quote = ch;
            out.push(ch);
            i += 1;
            while i < len {
                let c = chars[i];
                out.push(c);
                i += 1;
                if c == '\\' && i < len {
                    out.push(chars[i]);
                    i += 1;
                } else if c == quote {
                    break;
                }
            }
            continue;
        }

        // Rewrite K8s CEL helper `jsonPatch.escapeKey(` to registered function `escapeJsonPatchKey(`
        const ESCAPE_KEY_PREFIX: &[char] = &[
            'j', 's', 'o', 'n', 'P', 'a', 't', 'c', 'h', '.', 'e', 's', 'c', 'a', 'p', 'e', 'K',
            'e', 'y', '(',
        ];
        if i + ESCAPE_KEY_PREFIX.len() <= len
            && &chars[i..i + ESCAPE_KEY_PREFIX.len()] == ESCAPE_KEY_PREFIX
            && (i == 0
                || !(chars[i - 1].is_ascii_alphanumeric()
                    || chars[i - 1] == '_'
                    || chars[i - 1] == '.'))
        {
            out.push_str("escapeJsonPatchKey(");
            stack.push(Scope::Paren);
            i += ESCAPE_KEY_PREFIX.len();
            continue;
        }

        // Check for TypeName{...} or TypeName.sub.path{...} starting with an uppercase letter
        if ch.is_ascii_uppercase()
            && (i == 0
                || !(chars[i - 1].is_ascii_alphanumeric()
                    || chars[i - 1] == '_'
                    || chars[i - 1] == '.'))
        {
            let mut j = i + 1;
            while j < len
                && (chars[j].is_ascii_alphanumeric() || chars[j] == '_' || chars[j] == '.')
            {
                j += 1;
            }
            let mut k = j;
            while k < len && chars[k].is_ascii_whitespace() {
                k += 1;
            }
            if k < len && chars[k] == '{' {
                out.push('{');
                stack.push(Scope::Struct { expect_key: true });
                i = k + 1;
                continue;
            }
        }

        // Inside a Struct scope at key position, quote bare identifier keys before ':'
        if let Some(Scope::Struct { expect_key: true }) = stack.last().copied() {
            if ch.is_ascii_alphabetic() || ch == '_' {
                let mut j = i + 1;
                while j < len && (chars[j].is_ascii_alphanumeric() || chars[j] == '_') {
                    j += 1;
                }
                let mut k = j;
                while k < len && chars[k].is_ascii_whitespace() {
                    k += 1;
                }
                if k < len && chars[k] == ':' {
                    out.push('\'');
                    for &c in &chars[i..j] {
                        out.push(c);
                    }
                    out.push('\'');
                    out.push(':');
                    if let Some(Scope::Struct { expect_key }) = stack.last_mut() {
                        *expect_key = false;
                    }
                    i = k + 1;
                    continue;
                }
            }
        }

        match ch {
            '{' => {
                stack.push(Scope::Map);
                out.push(ch);
            }
            '[' => {
                stack.push(Scope::Bracket);
                out.push(ch);
            }
            '(' => {
                stack.push(Scope::Paren);
                out.push(ch);
            }
            '}' | ']' | ')' => {
                stack.pop();
                out.push(ch);
            }
            ',' => {
                if let Some(Scope::Struct { expect_key }) = stack.last_mut() {
                    *expect_key = true;
                }
                out.push(ch);
            }
            ':' => {
                if let Some(Scope::Struct { expect_key }) = stack.last_mut() {
                    *expect_key = false;
                }
                out.push(ch);
            }
            _ => out.push(ch),
        }

        i += 1;
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cel_evaluator_simple() {
        let mut evaluator = CELEvaluator::new();
        let mut context = CELContext::new();
        context.add_variable("x".to_string(), Value::Int(5));
        context.add_variable("y".to_string(), Value::Int(3));

        let result = evaluator.evaluate("x > y", &context).unwrap();
        assert!(result);

        let result = evaluator.evaluate("x < y", &context).unwrap();
        assert!(!result);
    }

    #[test]
    fn test_cel_evaluator_string() {
        let mut evaluator = CELEvaluator::new();
        let mut context = CELContext::new();
        context.add_variable(
            "name".to_string(),
            Value::String(Arc::new("test".to_string())),
        );

        let result = evaluator
            .evaluate_string("'Hello, ' + name", &context)
            .unwrap();
        assert_eq!(result, "Hello, test");
    }

    #[test]
    fn test_json_to_cel_value() {
        let json = serde_json::json!({
            "name": "test",
            "count": 42,
            "active": true,
            "tags": ["a", "b", "c"]
        });

        let cel_value = json_to_cel_value(&json).unwrap();
        match cel_value {
            Value::Map(map) => {
                let name_key = Key::String(Arc::new("name".to_string()));
                let count_key = Key::String(Arc::new("count".to_string()));
                let active_key = Key::String(Arc::new("active".to_string()));
                assert_eq!(
                    map.get(&name_key),
                    Some(&Value::String(Arc::new("test".to_string())))
                );
                assert_eq!(map.get(&count_key), Some(&Value::Int(42)));
                assert_eq!(map.get(&active_key), Some(&Value::Bool(true)));
            }
            _ => panic!("Expected map"),
        }
    }

    #[test]
    fn test_cel_context_for_admission() {
        let object = serde_json::json!({
            "spec": {
                "replicas": 3
            }
        });

        let context = CELContext::for_admission(&object, None, None).unwrap();
        assert!(context.variables.contains_key("object"));
        assert!(context.variables.contains_key("request"));
    }

    #[test]
    fn test_cel_admission_validation() {
        let mut evaluator = CELEvaluator::new();
        let object = serde_json::json!({
            "spec": {
                "replicas": 10
            }
        });

        let context = CELContext::for_admission(&object, None, None).unwrap();

        // This should fail because replicas > 5
        let result = evaluator
            .evaluate("object.spec.replicas <= 5", &context)
            .unwrap();
        assert!(!result);

        // This should pass
        let result = evaluator
            .evaluate("object.spec.replicas <= 100", &context)
            .unwrap();
        assert!(result);
    }

    #[test]
    fn test_type_check() {
        let mut evaluator = CELEvaluator::new();

        // Valid expression
        assert!(evaluator.type_check("x > 5").is_ok());

        // Note: Invalid expression testing skipped due to CEL library internals
        // The CEL library will catch syntax errors at runtime
    }

    /// Reproduces the K8s conformance test "should allow expressions to refer variables".
    /// A VAP defines:
    ///   variables: [{name: "replicas", expression: "object.spec.replicas"},
    ///               {name: "oddReplicas", expression: "variables.replicas % 2 == 1"}]
    ///   validations: [{expression: "variables.replicas > 1"},
    ///                 {expression: "variables.oddReplicas"}]
    /// With a 3-replica deployment, both validations should pass.
    #[test]
    fn test_cel_vap_variables_refer() {
        let mut evaluator = CELEvaluator::new();

        // Simulate a Deployment with 3 replicas
        let deployment = serde_json::json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "test-deploy", "namespace": "default"},
            "spec": {
                "replicas": 3,
                "selector": {"matchLabels": {"app": "test"}},
                "template": {
                    "metadata": {"labels": {"app": "test"}},
                    "spec": {"containers": [{"name": "c1", "image": "nginx"}]}
                }
            }
        });

        let mut context = CELContext::new();
        context.add_json_variable("object", &deployment).unwrap();

        // Step 1: Evaluate variable "replicas" = object.spec.replicas
        let replicas_val = evaluator
            .evaluate_to_value("object.spec.replicas", &context)
            .expect("should evaluate object.spec.replicas");
        assert_eq!(replicas_val, Value::Int(3));

        // Build the variables map incrementally (like the VAP code does)
        let mut var_map: HashMap<Key, Value> = HashMap::new();
        var_map.insert(Key::String(Arc::new("replicas".to_string())), replicas_val);
        context.add_variable(
            "variables".to_string(),
            Value::Map(Map {
                map: Arc::new(var_map.clone()),
            }),
        );

        // Step 2: Evaluate variable "oddReplicas" = variables.replicas % 2 == 1
        let odd_val = evaluator
            .evaluate_to_value("variables.replicas % 2 == 1", &context)
            .expect("should evaluate variables.replicas % 2 == 1");
        assert_eq!(odd_val, Value::Bool(true));

        var_map.insert(Key::String(Arc::new("oddReplicas".to_string())), odd_val);
        context.add_variable(
            "variables".to_string(),
            Value::Map(Map {
                map: Arc::new(var_map),
            }),
        );

        // Step 3: Evaluate validations
        let v1 = evaluator
            .evaluate("variables.replicas > 1", &context)
            .expect("should evaluate variables.replicas > 1");
        assert!(v1, "3 > 1 should be true");

        let v2 = evaluator
            .evaluate("variables.oddReplicas", &context)
            .expect("should evaluate variables.oddReplicas");
        assert!(v2, "oddReplicas (3 % 2 == 1) should be true");
    }

    /// Test that 1-replica deployment fails variables-based validation.
    #[test]
    fn test_cel_vap_variables_reject_low_replicas() {
        let mut evaluator = CELEvaluator::new();

        let deployment = serde_json::json!({
            "spec": {"replicas": 1}
        });

        let mut context = CELContext::new();
        context.add_json_variable("object", &deployment).unwrap();

        let replicas_val = evaluator
            .evaluate_to_value("object.spec.replicas", &context)
            .unwrap();

        let mut var_map: HashMap<Key, Value> = HashMap::new();
        var_map.insert(Key::String(Arc::new("replicas".to_string())), replicas_val);
        context.add_variable(
            "variables".to_string(),
            Value::Map(Map {
                map: Arc::new(var_map),
            }),
        );

        // 1 > 1 should be false
        let v1 = evaluator
            .evaluate("variables.replicas > 1", &context)
            .unwrap();
        assert!(!v1, "1 > 1 should be false");
    }

    /// Test namespaceObject in CEL context (used by "should validate against a Deployment").
    #[test]
    fn test_cel_namespace_object() {
        let mut evaluator = CELEvaluator::new();

        let ns = serde_json::json!({
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {"name": "test-ns"}
        });

        let mut context = CELContext::new();
        context.add_json_variable("namespaceObject", &ns).unwrap();

        let result = evaluator
            .evaluate("namespaceObject.metadata.name == 'test-ns'", &context)
            .unwrap();
        assert!(result);
    }

    #[test]
    fn test_cel_evaluate_to_json_and_k8s_constructors() {
        let mut evaluator = CELEvaluator::new();
        let pod = serde_json::json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": "demo", "namespace": "default"},
            "spec": {"containers": [{"name": "app", "image": "nginx"}]}
        });

        let mut context = CELContext::new();
        context.add_json_variable("object", &pod).unwrap();

        let apply_val = evaluator
            .evaluate_to_json(
                "Object{metadata: Object.metadata{labels: {'injected': 'true', 'pod': object.metadata.name}}}",
                &context,
            )
            .unwrap();
        assert_eq!(apply_val["metadata"]["labels"]["injected"], "true");
        assert_eq!(apply_val["metadata"]["labels"]["pod"], "demo");

        let patch_val = evaluator
            .evaluate_to_json(
                "[JSONPatch{op: 'add', path: '/metadata/labels/env', value: 'prod'}]",
                &context,
            )
            .unwrap();
        assert!(patch_val.is_array());
        assert_eq!(patch_val[0]["op"], "add");
        assert_eq!(patch_val[0]["path"], "/metadata/labels/env");
        assert_eq!(patch_val[0]["value"], "prod");
    }

    #[test]
    fn test_cel_has_and_json_patch_escape_key_on_deployment() {
        let mut evaluator = CELEvaluator::new();

        // Deployment without metadata.annotations
        let deploy_no_ann = serde_json::json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": { "name": "marker-deployment", "namespace": "test-ns" },
            "spec": { "replicas": 1 }
        });
        let mut ctx_no_ann = CELContext::new();
        ctx_no_ann
            .add_json_variable("object", &deploy_no_ann)
            .unwrap();

        let expr = r#"
            // Add annotation whether or not metadata.annotations already exists
            !has(object.metadata.annotations) ? [
                JSONPatch{
                    op: "add",
                    path: "/metadata/annotations",
                    value: {"example.com/mutated": "true"}
                }
            ] : [
                JSONPatch{
                    op: "add",
                    path: "/metadata/annotations/" + jsonPatch.escapeKey("example.com/mutated"),
                    value: "true"
                }
            ]
        "#;

        let patch1 = evaluator.evaluate_to_json(expr, &ctx_no_ann).unwrap();
        assert_eq!(patch1[0]["op"], "add");
        assert_eq!(patch1[0]["path"], "/metadata/annotations");
        assert_eq!(patch1[0]["value"]["example.com/mutated"], "true");

        // Deployment with existing metadata.annotations
        let deploy_with_ann = serde_json::json!({
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {
                "name": "marker-deployment",
                "namespace": "test-ns",
                "annotations": { "existing": "1" }
            },
            "spec": { "replicas": 1 }
        });
        let mut ctx_with_ann = CELContext::new();
        ctx_with_ann
            .add_json_variable("object", &deploy_with_ann)
            .unwrap();

        let patch2 = evaluator.evaluate_to_json(expr, &ctx_with_ann).unwrap();
        assert_eq!(patch2[0]["op"], "add");
        assert_eq!(
            patch2[0]["path"],
            "/metadata/annotations/example.com~1mutated"
        );
        assert_eq!(patch2[0]["value"], "true");
    }
}
