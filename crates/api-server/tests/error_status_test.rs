//! The Status body an error turns into: upstream messages and StatusDetails
//! name the object (`details.name`, and the resource as `details.kind`).

use axum::response::IntoResponse;
use rusternetes_common::Error;
use serde_json::{json, Value};

async fn status_of(error: Error) -> Value {
    let response = error.into_response();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn not_found_details_name_the_object() {
    let status = status_of(Error::NotFound("/registry/pods/default/web".into())).await;
    assert_eq!(status["message"], "pods \"web\" not found");
    assert_eq!(status["details"], json!({"name": "web", "kind": "pods"}));

    let status = status_of(Error::NotFound("nodes \"node-9\" not found".into())).await;
    assert_eq!(
        status["details"],
        json!({"name": "node-9", "kind": "nodes"})
    );
}

#[tokio::test]
async fn already_exists_names_the_object_not_the_storage_key() {
    let status = status_of(Error::AlreadyExists(
        "/registry/configmaps/default/app-config".into(),
    ))
    .await;
    assert_eq!(status["code"], 409);
    assert_eq!(status["reason"], "AlreadyExists");
    assert_eq!(
        status["message"],
        "configmaps \"app-config\" already exists"
    );
    assert_eq!(
        status["details"],
        json!({"name": "app-config", "kind": "configmaps"})
    );
}

#[tokio::test]
async fn a_conflict_that_names_no_object_has_no_details() {
    let status = status_of(Error::Conflict(
        "resourceVersion mismatch: resource was modified (expected: 1, current: 71847)".into(),
    ))
    .await;
    assert_eq!(status["reason"], "Conflict");
    assert!(status.get("details").is_none(), "{status}");
}
