//! exec and attach for the pods of this node over WebSocket, which the API
//! server passes on.
//!
//! Channels: 0 stdin (in), 1 stdout, 2 stderr, 3 status (a `metav1.Status`
//! as JSON, then the socket closes). The end of stdin is `[255, 0]` (v5) or
//! an empty stdin frame.

use crate::backend::{
    ContainerBackend, CreateExecOptions, LogOutput, LogsOptions, StartExecResults,
};
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, RawQuery};
use axum::response::{IntoResponse, Response};
use futures::{SinkExt, StreamExt};
use rusternetes_common::resources::pod::pod_container_name;
use std::sync::Arc;
use tokio::io::AsyncWriteExt;

/// The WebSocket subprotocols the node speaks for exec and attach.
pub const PROTOCOLS: [&str; 3] = ["v5.channel.k8s.io", "v4.channel.k8s.io", "channel.k8s.io"];

/// Exec/attach options from the query (`command` repeats).
#[derive(Debug, Default, Clone, PartialEq)]
pub struct StreamQuery {
    pub command: Vec<String>,
    pub stdin: bool,
    pub tty: bool,
}

impl StreamQuery {
    pub fn parse(raw: Option<&str>) -> Self {
        let mut q = StreamQuery::default();
        let on = |v: &str| v == "true" || v == "1";
        for (k, v) in url::form_urlencoded::parse(raw.unwrap_or("").as_bytes()) {
            match k.as_ref() {
                "command" => q.command.push(v.into_owned()),
                "stdin" => q.stdin = on(&v),
                "tty" => q.tty = on(&v),
                _ => {}
            }
        }
        q
    }
}

/// The v4/v5 status frame for `exit_code`.
pub fn status_frame(exit_code: i64) -> Vec<u8> {
    let status = if exit_code == 0 {
        r#"{"metadata":{},"status":"Success"}"#.to_string()
    } else {
        format!(
            r#"{{"metadata":{{}},"status":"Failure","message":"command terminated with non-zero exit code: error executing command [exit {0}], exit code {0}","reason":"NonZeroExitCode","details":{{"causes":[{{"reason":"ExitCode","message":"{0}"}}]}}}}"#,
            exit_code
        )
    };
    let mut f = vec![3u8];
    f.extend_from_slice(status.as_bytes());
    f
}

fn failure_frame(message: &str) -> Vec<u8> {
    let mut f = vec![3u8];
    f.extend_from_slice(
        serde_json::json!({"metadata": {}, "status": "Failure", "message": message})
            .to_string()
            .as_bytes(),
    );
    f
}

/// `GET /exec/{namespace}/{pod}/{container}?command=…&stdin=…` (WebSocket).
pub async fn exec(
    backend: Arc<dyn ContainerBackend>,
    Path((namespace, pod, container)): Path<(String, String, String)>,
    RawQuery(raw): RawQuery,
    ws: WebSocketUpgrade,
) -> Response {
    let q = StreamQuery::parse(raw.as_deref());
    let name = pod_container_name(&namespace, &pod, &container);
    ws.protocols(PROTOCOLS)
        .on_upgrade(move |socket| run_exec(socket, backend, name, q))
        .into_response()
}

/// Run `q.command` in container `name` and stream it over `socket`.
pub async fn run_exec(
    socket: WebSocket,
    backend: Arc<dyn ContainerBackend>,
    name: String,
    q: StreamQuery,
) {
    let (mut tx, mut rx) = socket.split();
    let started = async {
        let id = backend
            .create_exec(
                &name,
                CreateExecOptions {
                    cmd: Some(q.command.clone()),
                    attach_stdout: Some(true),
                    attach_stderr: Some(true),
                    attach_stdin: Some(q.stdin),
                    tty: Some(q.tty),
                    timeout_secs: None,
                },
            )
            .await?;
        let r = backend.start_exec(&id).await?;
        Ok::<_, anyhow::Error>((id, r))
    }
    .await;
    let (id, results) = match started {
        Ok(v) => v,
        Err(e) => {
            let _ = tx
                .send(Message::Binary(failure_frame(&e.to_string())))
                .await;
            let _ = tx.close().await;
            return;
        }
    };
    let (mut output, input) = match results {
        StartExecResults::Attached { output, input } => (output, input),
        StartExecResults::Detached => (futures::stream::empty().boxed(), None),
    };

    // Client → exec stdin, until the client closes stdin or the socket.
    let reader = tokio::spawn(async move {
        let mut input = input;
        while let Some(Ok(msg)) = rx.next().await {
            match msg {
                Message::Binary(d) => match d.split_first() {
                    Some((0, payload)) if payload.is_empty() => {
                        if let Some(mut w) = input.take() {
                            let _ = w.shutdown().await;
                        }
                    }
                    Some((0, payload)) => {
                        if let Some(w) = input.as_mut() {
                            if w.write_all(payload).await.is_err() || w.flush().await.is_err() {
                                input = None;
                            }
                        }
                    }
                    Some((255, [0])) => {
                        if let Some(mut w) = input.take() {
                            let _ = w.shutdown().await;
                        }
                    }
                    _ => {}
                },
                Message::Close(_) => break,
                _ => {}
            }
        }
        if let Some(mut w) = input.take() {
            let _ = w.shutdown().await;
        }
    });

    // Exec output → client.
    while let Some(chunk) = output.next().await {
        let frame = match chunk {
            Ok(LogOutput::StdErr { message }) => [&[2u8][..], &message].concat(),
            Ok(LogOutput::StdOut { message }) | Ok(LogOutput::Console { message }) => {
                [&[1u8][..], &message].concat()
            }
            Ok(LogOutput::StdIn { .. }) => continue,
            Err(_) => break,
        };
        if tx.send(Message::Binary(frame)).await.is_err() {
            reader.abort();
            return;
        }
    }

    // The exit code is written just before the output closes; wait briefly
    // for a runtime that records it a little later.
    let mut exit = None;
    for _ in 0..50 {
        match backend.inspect_exec(&id).await {
            Ok(i) if i.running == Some(false) => {
                exit = i.exit_code;
                break;
            }
            Ok(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
            Err(_) => break,
        }
    }
    let _ = tx
        .send(Message::Binary(status_frame(exit.unwrap_or(0))))
        .await;
    let _ = tx
        .send(Message::Close(Some(CloseFrame {
            code: 1000,
            reason: "".into(),
        })))
        .await;
    reader.abort();
}

/// `GET /attach/{namespace}/{pod}/{container}` (WebSocket): the container's
/// output from now on, until it stops. Its stdin is not attached (the
/// youki backend gives containers /dev/null).
pub async fn attach(
    backend: Arc<dyn ContainerBackend>,
    Path((namespace, pod, container)): Path<(String, String, String)>,
    ws: WebSocketUpgrade,
) -> Response {
    let name = pod_container_name(&namespace, &pod, &container);
    ws.protocols(PROTOCOLS)
        .on_upgrade(move |socket| async move {
            let (mut tx, mut rx) = socket.split();
            let mut logs = backend.logs(
                &name,
                LogsOptions {
                    stdout: true,
                    stderr: true,
                    tail: "0".into(),
                    follow: true,
                },
            );
            loop {
                tokio::select! {
                    chunk = logs.next() => match chunk {
                        Some(Ok(c)) => {
                            let ch = if matches!(c, LogOutput::StdErr { .. }) { 2u8 } else { 1u8 };
                            let body = c.into_bytes();
                            if tx.send(Message::Binary([&[ch][..], &body].concat())).await.is_err() {
                                return;
                            }
                        }
                        Some(Err(e)) => {
                            let _ = tx.send(Message::Binary(failure_frame(&e.to_string()))).await;
                            break;
                        }
                        None => {
                            let _ = tx.send(Message::Binary(status_frame(0))).await;
                            break;
                        }
                    },
                    msg = rx.next() => match msg {
                        Some(Ok(Message::Close(_))) | None | Some(Err(_)) => return,
                        _ => {}
                    },
                }
            }
            let _ = tx.close().await;
        })
        .into_response()
}

/// The node server's streaming routes over `backend`.
pub fn routes(backend: Arc<dyn ContainerBackend>) -> axum::Router {
    use axum::routing::get;
    let for_attach = backend.clone();
    axum::Router::new()
        .route(
            "/exec/:namespace/:pod/:container",
            get(move |path, query, ws| exec(backend.clone(), path, query, ws)),
        )
        .route(
            "/attach/:namespace/:pod/:container",
            get(move |path, ws| attach(for_attach.clone(), path, ws)),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::fake::FakeBackend;
    use tokio_tungstenite::tungstenite::Message as C;

    async fn serve(backend: Arc<dyn ContainerBackend>) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, routes(backend)).await.unwrap() });
        addr
    }

    #[test]
    fn query_with_repeated_commands() {
        let q = StreamQuery::parse(Some(
            "command=sh&command=-c&command=echo+hi%3B+exit+3&stdin=true&tty=1",
        ));
        assert_eq!(q.command, ["sh", "-c", "echo hi; exit 3"]);
        assert!(q.stdin && q.tty);
    }

    #[test]
    fn status_frames() {
        assert_eq!(
            &status_frame(0)[1..],
            br#"{"metadata":{},"status":"Success"}"#
        );
        let f: serde_json::Value = serde_json::from_slice(&status_frame(3)[1..]).unwrap();
        assert_eq!(f["reason"], "NonZeroExitCode");
        assert_eq!(f["details"]["causes"][0]["message"], "3");
    }

    #[tokio::test]
    async fn exec_streams_stdin_through_and_reports_success() {
        let b = Arc::new(FakeBackend::new("fake"));
        b.add("default_web_app", "running", 0);
        let addr = serve(b).await;
        let url = format!("ws://{}/exec/default/web/app?command=cat&stdin=true", addr);
        let mut req =
            tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(url)
                .unwrap();
        req.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            "v5.channel.k8s.io".parse().unwrap(),
        );
        let (mut ws, resp) = tokio_tungstenite::connect_async(req).await.unwrap();
        assert_eq!(
            resp.headers()["sec-websocket-protocol"],
            "v5.channel.k8s.io"
        );
        ws.send(C::Binary(b"\0hello\n".to_vec())).await.unwrap();
        ws.send(C::Binary(vec![255, 0])).await.unwrap();
        let mut out = Vec::new();
        let mut status = Vec::new();
        while let Some(Ok(m)) = ws.next().await {
            if let C::Binary(d) = m {
                match d[0] {
                    1 => out.extend_from_slice(&d[1..]),
                    3 => status = d[1..].to_vec(),
                    _ => {}
                }
            }
        }
        assert_eq!(out, b"hello\n");
        assert_eq!(status, br#"{"metadata":{},"status":"Success"}"#);
    }

    #[tokio::test]
    async fn exec_reports_exit_code_and_stderr() {
        let b = Arc::new(FakeBackend::new("fake"));
        b.add("default_web_app", "running", 0);
        let addr = serve(b).await;
        let url = format!("ws://{}/exec/default/web/app?command=false", addr);
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let mut err = Vec::new();
        let mut status = Vec::new();
        while let Some(Ok(m)) = ws.next().await {
            if let C::Binary(d) = m {
                match d[0] {
                    2 => err.extend_from_slice(&d[1..]),
                    3 => status = d[1..].to_vec(),
                    _ => {}
                }
            }
        }
        assert_eq!(err, b"failed\n");
        let s: serde_json::Value = serde_json::from_slice(&status).unwrap();
        assert_eq!(s["details"]["causes"][0]["message"], "1");
    }
}
