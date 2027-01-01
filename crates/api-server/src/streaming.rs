//! WebSocket streaming support for exec, attach, and port-forward
//!
//! Proxies exec requests to the kubelet's HTTP endpoint,
//! keeping the API server runtime-agnostic.

use anyhow::Context;
use axum::extract::ws::{Message, WebSocket};
use futures::{SinkExt, StreamExt};
use rusternetes_common::resources::Pod;
use tracing::{debug, error, info};

/// Send the buffered result from a noninteractive local runtime (CRI ExecSync).
pub(crate) async fn send_local_exec_output(
    mut socket: WebSocket,
    result: anyhow::Result<crate::state::ExecOutput>,
    stdout: bool,
    stderr: bool,
) {
    let status = match result {
        Ok(output) => {
            for (channel, enabled, data) in [(1, stdout, output.stdout), (2, stderr, output.stderr)]
            {
                if enabled && !data.is_empty() {
                    let mut frame = vec![channel];
                    frame.extend(data);
                    if socket.send(Message::Binary(frame)).await.is_err() {
                        return;
                    }
                }
            }
            if output.exit_code == 0 {
                serde_json::json!({"status": "Success"})
            } else {
                serde_json::json!({
                    "status": "Failure",
                    "message": format!("command terminated with exit code {}", output.exit_code),
                    "reason": "NonZeroExitCode",
                    "details": {"causes": [{"reason": "ExitCode", "message": output.exit_code.to_string()}]},
                })
            }
        }
        Err(error) => serde_json::json!({"status": "Failure", "message": error.to_string()}),
    };
    let mut frame = vec![3];
    frame.extend(status.to_string().into_bytes());
    let _ = socket.send(Message::Binary(frame)).await;
    let _ = socket
        .send(Message::Close(Some(axum::extract::ws::CloseFrame {
            code: 1000,
            reason: "".into(),
        })))
        .await;
}

/// Handle WebSocket exec by proxying to the kubelet
///
/// Implements the Kubernetes `v5.channel.k8s.io` (and back-compat `v4`/`v1`)
/// WebSocket exec protocol. Channels are prefixed on every binary frame:
///   0 = stdin (client → server)
///   1 = stdout (server → client)
///   2 = stderr (server → client)
///   3 = error / status (server → client, JSON-encoded `metav1.Status`)
///   4 = resize (client → server, TerminalSize JSON for TTY)
///
/// `v5` additionally supports a "close stream" control message: a binary
/// frame containing only the channel byte indicates the client has finished
/// sending on that stream. We honor this by closing stdin to the runtime
/// so processes like `cat` exit cleanly.
#[allow(clippy::too_many_arguments)]
pub async fn handle_ws_exec(
    mut socket: WebSocket,
    pod: Pod,
    container_name: String,
    command: Vec<String>,
    stdin: bool,
    _stdout: bool,
    _stderr: bool,
    tty: bool,
) {
    let container_id = rusternetes_common::resources::pod::pod_container_name(
        rusternetes_common::resources::pod::pod_namespace(&pod),
        &pod.metadata.name,
        &container_name,
    );

    debug!("WS exec direct Docker for container: {}", container_id);

    // Execute directly via Docker/Podman (API server has container socket mounted)
    use bollard::exec::{CreateExecOptions, StartExecResults};
    use bollard::Docker;

    // Use a shared Docker client to avoid connection issues from creating
    // a new client per exec call.
    static DOCKER_CLIENT: std::sync::OnceLock<Docker> = std::sync::OnceLock::new();
    let docker = DOCKER_CLIENT.get_or_init(|| {
        Docker::connect_with_local_defaults().expect("Failed to connect to container runtime")
    });
    info!(
        "WS exec: using container runtime client for {} (stdin={}, tty={})",
        container_id, stdin, tty
    );

    let exec_config = CreateExecOptions {
        cmd: Some(command.iter().map(|s| s.as_str()).collect()),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        attach_stdin: Some(stdin),
        tty: Some(tty),
        ..Default::default()
    };

    let exec = match docker.create_exec(&container_id, exec_config).await {
        Ok(e) => {
            info!("WS exec: created exec {} for {}", e.id, container_id);
            e
        }
        Err(e) => {
            error!("WS exec: create_exec failed for {}: {}", container_id, e);
            let _ = socket
                .send(Message::Binary(
                    std::iter::once(3u8)
                        .chain(format!("Exec error: {}", e).bytes())
                        .collect(),
                ))
                .await;
            let _ = socket.close().await;
            return;
        }
    };

    let output = match docker
        .start_exec(
            &exec.id,
            Some(bollard::exec::StartExecOptions {
                detach: false,
                ..Default::default()
            }),
        )
        .await
    {
        Ok(o) => o,
        Err(e) => {
            let _ = socket
                .send(Message::Binary(
                    std::iter::once(3u8)
                        .chain(format!("Start exec error: {}", e).bytes())
                        .collect(),
                ))
                .await;
            let _ = socket.close().await;
            return;
        }
    };

    // Split WebSocket into sender and receiver so we can read client messages
    // (stdin, close) concurrently with writing exec output.
    let (mut ws_sender, mut ws_receiver) = socket.split();

    let (mut output_stream, exec_input) = match output {
        StartExecResults::Attached { output, input } => (output, Some(input)),
        StartExecResults::Detached => {
            // No streams to attach — just send a Success status and close.
            let mut status_data = vec![3u8];
            status_data.extend_from_slice(br#"{"status":"Success"}"#);
            let _ = ws_sender.send(Message::Binary(status_data)).await;
            let _ = ws_sender
                .send(Message::Close(Some(axum::extract::ws::CloseFrame {
                    code: 1000,
                    reason: "".to_string().into(),
                })))
                .await;
            return;
        }
    };

    // Spawn a task to drain incoming WebSocket messages and forward stdin to
    // the exec process. Without this drain, client pings/close frames stall
    // the connection. v5 also defines a "close stream" message (just the
    // channel byte) which we honor by dropping the writer half for stdin.
    let client_closed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let client_closed2 = client_closed.clone();
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        let mut exec_input = exec_input;
        while let Some(msg) = ws_receiver.next().await {
            match msg {
                Ok(Message::Close(_)) | Err(_) => {
                    client_closed2.store(true, std::sync::atomic::Ordering::Relaxed);
                    if let Some(mut w) = exec_input.take() {
                        let _ = w.shutdown().await;
                    }
                    break;
                }
                Ok(Message::Binary(data)) if !data.is_empty() => {
                    let channel = data[0];
                    let payload = &data[1..];
                    // Channel 0 is stdin; channels 1-3 are server→client only,
                    // channel 4 (resize) is accepted but not acted on since
                    // bollard doesn't expose resize_exec here.
                    if channel == 0 {
                        if payload.is_empty() {
                            // v5 close-stream signal for stdin
                            if let Some(mut w) = exec_input.take() {
                                let _ = w.shutdown().await;
                            }
                        } else if let Some(w) = exec_input.as_mut() {
                            if w.write_all(payload).await.is_err() {
                                let _ = w.shutdown().await;
                                exec_input = None;
                            } else {
                                let _ = w.flush().await;
                            }
                        }
                    }
                }
                _ => {} // ignore text frames, pings, pongs
            }
        }
    });

    // Stream output to WebSocket using v5.channel.k8s.io protocol
    // Channel prefix: 0=stdin, 1=stdout, 2=stderr, 3=error
    // K8s protocol requires channel 1 (stdout) to appear before channel 3 (status).
    // Send an initial empty stdout frame so the client sees ch1 first, even if the
    // exec command produces no output or finishes before we read from the stream.
    let _ = ws_sender.send(Message::Binary(vec![1u8])).await;

    loop {
        match tokio::time::timeout(std::time::Duration::from_secs(1), output_stream.next()).await {
            Ok(Some(Ok(msg))) => match msg {
                bollard::container::LogOutput::StdOut { message } => {
                    let mut data = vec![1u8]; // stdout channel
                    data.extend_from_slice(&message);
                    if ws_sender.send(Message::Binary(data)).await.is_err() {
                        break;
                    }
                }
                bollard::container::LogOutput::StdErr { message } => {
                    let mut data = vec![2u8]; // stderr channel
                    data.extend_from_slice(&message);
                    if ws_sender.send(Message::Binary(data)).await.is_err() {
                        break;
                    }
                }
                // Some runtimes (TTY mode) deliver everything as Console.
                // Treat console output as stdout for client compatibility.
                bollard::container::LogOutput::Console { message } => {
                    let mut data = vec![1u8];
                    data.extend_from_slice(&message);
                    if ws_sender.send(Message::Binary(data)).await.is_err() {
                        break;
                    }
                }
                _ => {}
            },
            Ok(Some(Err(_))) | Ok(None) => break,
            Err(_) => {
                // 1s timeout hit — check if command finished
                if let Ok(info) = docker.inspect_exec(&exec.id).await {
                    if !info.running.unwrap_or(false) {
                        break;
                    }
                } else {
                    break;
                }
                // Also bail if client disconnected
                if client_closed.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
            }
        }
    }

    // Send exit code as status on error channel (channel 3).
    // Only send for v4/v5 protocols — v1 (channel.k8s.io) doesn't use
    // the status channel and clients fail if they see non-stdout data.
    // K8s ref: staging/src/k8s.io/client-go/tools/remotecommand/v4.go
    let exit_code = docker
        .inspect_exec(&exec.id)
        .await
        .ok()
        .and_then(|info| info.exit_code)
        .unwrap_or(0);
    info!(
        "WS exec: command finished for {} with exit_code={}",
        container_id, exit_code
    );

    let is_v1 = V1_PROTOCOL_FLAG.load(std::sync::atomic::Ordering::Relaxed);
    if !is_v1 || exit_code != 0 {
        // v4/v5: always send status. v1: only send for non-zero exit (error reporting).
        let status_json = if exit_code == 0 {
            r#"{"status":"Success"}"#.to_string()
        } else {
            format!(
                r#"{{"status":"Failure","message":"command terminated with exit code {}","reason":"NonZeroExitCode","details":{{"causes":[{{"reason":"ExitCode","message":"{}"}}]}}}}"#,
                exit_code, exit_code
            )
        };
        let mut status_data = vec![3u8];
        status_data.extend_from_slice(status_json.as_bytes());
        let _ = ws_sender.send(Message::Binary(status_data)).await;
    }

    // Send proper close frame. The client (client-go) expects a 1000 close after
    // receiving status on channel 3. Wait briefly then close.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let close_frame = axum::extract::ws::CloseFrame {
        code: 1000,
        reason: "".to_string().into(),
    };
    let _ = ws_sender.send(Message::Close(Some(close_frame))).await;
    debug!("WS exec completed for {}", container_id);
}

/// Whether this API server reaches a Docker or Podman socket itself.
pub async fn local_runtime_reachable() -> bool {
    let Ok(docker) = bollard::Docker::connect_with_local_defaults() else {
        return false;
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), docker.ping())
        .await
        .is_ok_and(|answer| answer.is_ok())
}

/// The InternalIP of the pod's node.
pub async fn node_ip(state: &crate::state::ApiServerState, pod: &Pod) -> anyhow::Result<String> {
    use rusternetes_storage::Storage;
    let node_name = pod
        .spec
        .as_ref()
        .and_then(|s| s.node_name.as_ref())
        .context("pod is not on a node")?;
    let node: rusternetes_common::resources::Node = state
        .storage
        .get(&rusternetes_storage::build_key("nodes", None, node_name))
        .await?;
    node.status
        .iter()
        .flat_map(|s| s.addresses.iter().flatten())
        .find(|a| a.address_type == "InternalIP")
        .map(|a| a.address.clone())
        .with_context(|| format!("node {node_name} has no InternalIP"))
}

/// The path of `verb` (`exec` or `attach`) on a kubelet, with its options.
pub fn kubelet_stream_path(
    verb: &str,
    pod: &Pod,
    container: &str,
    command: &[String],
    stdin: bool,
    tty: bool,
) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.extend_pairs(command.iter().map(|c| ("command", c)));
    query.append_pair("stdin", &stdin.to_string());
    query.append_pair("tty", &tty.to_string());
    format!(
        "/{verb}/{}/{}/{container}?{}",
        pod.metadata.namespace.as_deref().unwrap_or("default"),
        pod.metadata.name,
        query.finish()
    )
}

pub type KubeletSocket = tokio_tungstenite::WebSocketStream<Box<dyn crate::kubelet_client::Io>>;

/// Open the WebSocket `path` of the kubelet on the pod's node.
pub async fn connect_to_kubelet(
    state: &crate::state::ApiServerState,
    pod: &Pod,
    path: &str,
) -> anyhow::Result<KubeletSocket> {
    let ip = node_ip(state, pod).await?;
    let io = state.kubelet_client.connect(&ip).await?;
    open_websocket(io, &crate::kubelet_client::authority(&ip), path).await
}

async fn open_websocket(
    io: Box<dyn crate::kubelet_client::Io>,
    host: &str,
    path: &str,
) -> anyhow::Result<KubeletSocket> {
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, http::HeaderValue};
    // `io` has the TLS already
    let mut request = format!("ws://{host}{path}").into_client_request()?;
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        HeaderValue::from_static("v5.channel.k8s.io, v4.channel.k8s.io"),
    );
    let (socket, _) = tokio_tungstenite::client_async(request, io).await?;
    Ok(socket)
}

/// Pass the frames of the client and the kubelet on to each other. A v1 client
/// (`channel.k8s.io`) gets no Success status: it has no channel for it.
pub async fn pass_on(client: WebSocket, kubelet: KubeletSocket, is_v1: bool) {
    use tokio_tungstenite::tungstenite::Message as KubeletMessage;
    let (mut client_tx, mut client_rx) = client.split();
    let (mut kubelet_tx, mut kubelet_rx) = kubelet.split();
    let up = async {
        while let Some(Ok(message)) = client_rx.next().await {
            let sent = match message {
                Message::Binary(frame) => kubelet_tx.send(KubeletMessage::Binary(frame)).await,
                Message::Close(_) => break,
                _ => continue,
            };
            if sent.is_err() {
                break;
            }
        }
        let _ = kubelet_tx.close().await;
    };
    let down = async {
        while let Some(Ok(message)) = kubelet_rx.next().await {
            match message {
                KubeletMessage::Binary(frame) if is_v1 && is_success(&frame) => {}
                KubeletMessage::Binary(frame) => {
                    if client_tx.send(Message::Binary(frame)).await.is_err() {
                        break;
                    }
                }
                KubeletMessage::Close(_) => break,
                _ => {}
            }
        }
        let close = axum::extract::ws::CloseFrame {
            code: 1000,
            reason: "".into(),
        };
        let _ = client_tx.send(Message::Close(Some(close))).await;
    };
    // the kubelet ends the stream, also after the client has closed its side
    tokio::pin!(up, down);
    tokio::select! {
        _ = &mut down => {}
        _ = &mut up => {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(5), down).await;
        }
    }
}

/// Whether `frame` is a Success status on channel 3.
fn is_success(frame: &[u8]) -> bool {
    frame.split_first().is_some_and(|(channel, status)| {
        *channel == 3
            && serde_json::from_slice::<serde_json::Value>(status)
                .is_ok_and(|s| s["status"] == "Success")
    })
}

/// Handle WebSocket attach
pub async fn handle_ws_attach(
    mut socket: WebSocket,
    pod: Pod,
    container_name: String,
    _stdin: bool,
    _stdout: bool,
    _stderr: bool,
    _tty: bool,
) {
    info!(
        "WS attach: pod={}, container={}",
        pod.metadata.name, container_name
    );
    let _ = socket
        .send(Message::Text(
            "Attach not fully implemented in proxy mode".into(),
        ))
        .await;
    let _ = socket.close().await;
}

/// Simple URL encoding
fn urlencoding_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            b' ' => "+".to_string(),
            _ => format!("%{:02X}", b),
        })
        .collect()
}

/// Alias for backward compatibility with pod_subresources.rs
#[allow(clippy::too_many_arguments)]
pub async fn handle_exec_websocket(
    socket: WebSocket,
    pod: Pod,
    container_name: String,
    command: Vec<String>,
    stdin: bool,
    stdout: bool,
    stderr: bool,
    tty: bool,
) {
    handle_ws_exec(
        socket,
        pod,
        container_name,
        command,
        stdin,
        stdout,
        stderr,
        tty,
    )
    .await
}

/// Exec with protocol awareness — v1 doesn't use channel 3 for status
#[allow(clippy::too_many_arguments)]
pub async fn handle_exec_websocket_with_protocol(
    socket: WebSocket,
    pod: Pod,
    container_name: String,
    command: Vec<String>,
    stdin: bool,
    stdout: bool,
    stderr: bool,
    tty: bool,
    is_v1_protocol: bool,
) {
    // Set the v1 flag so handle_ws_exec can check it
    V1_PROTOCOL_FLAG.store(is_v1_protocol, std::sync::atomic::Ordering::Relaxed);
    handle_ws_exec(
        socket,
        pod,
        container_name,
        command,
        stdin,
        stdout,
        stderr,
        tty,
    )
    .await
}

/// Global flag for v1 protocol detection (per-request via task-local would be better,
/// but this works since exec calls are serialized per connection)
static V1_PROTOCOL_FLAG: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Alias for backward compatibility
pub async fn handle_attach_websocket(
    socket: WebSocket,
    pod: Pod,
    container_name: String,
    stdin: bool,
    stdout: bool,
    stderr: bool,
    tty: bool,
) {
    handle_ws_attach(socket, pod, container_name, stdin, stdout, stderr, tty).await
}

/// Handle WebSocket port-forward
///
/// Implements the Kubernetes `v4.channel.k8s.io` port-forward protocol. Each
/// requested port `i` gets two channels: `2*i` carries data in both
/// directions and `2*i+1` carries errors from the server. Every binary frame
/// starts with its channel byte. Before any data, the server sends one frame
/// per channel holding the channel byte and the port as a little-endian u16.
pub async fn handle_portforward_websocket(socket: WebSocket, pod: Pod, ports: Vec<u16>) {
    let pod_ip = match pod.status.as_ref().and_then(|s| s.pod_ip.as_ref()) {
        Some(ip) => ip.clone(),
        None => {
            let mut socket = socket;
            let _ = socket.send(Message::Text("Pod has no IP".into())).await;
            let _ = socket.close().await;
            return;
        }
    };

    run_portforward(socket, &pod_ip, &ports).await;
}

/// Frame announcing `port` on `channel`.
fn portforward_header_frame(channel: u8, port: u16) -> Vec<u8> {
    let port = port.to_le_bytes();
    vec![channel, port[0], port[1]]
}

/// Frame carrying `data` on `channel`.
fn portforward_data_frame(channel: u8, data: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(data.len() + 1);
    frame.push(channel);
    frame.extend_from_slice(data);
    frame
}

/// Forward every port in `ports` to `host` over `socket` until the client
/// closes it or every target connection has ended.
async fn run_portforward(socket: WebSocket, host: &str, ports: &[u16]) {
    use std::collections::HashMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::sync::mpsc;
    use tokio::task::JoinSet;

    let (mut ws_tx, mut ws_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(64);

    let writer = tokio::spawn(async move {
        while let Some(message) = out_rx.recv().await {
            if ws_tx.send(message).await.is_err() {
                return;
            }
        }
        let _ = ws_tx.close().await;
    });

    let mut readers = JoinSet::new();
    let mut tcp_writers = HashMap::new();

    for (index, port) in ports.iter().enumerate() {
        let data_channel = (index * 2) as u8;
        let error_channel = data_channel + 1;
        for channel in [data_channel, error_channel] {
            let frame = portforward_header_frame(channel, *port);
            if out_tx.send(Message::Binary(frame)).await.is_err() {
                return;
            }
        }

        let target = format!("{}:{}", host, port);
        match TcpStream::connect(&target).await {
            Ok(tcp) => {
                let (mut tcp_read, tcp_write) = tcp.into_split();
                tcp_writers.insert(data_channel, tcp_write);
                let out_tx = out_tx.clone();
                readers.spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    loop {
                        match tcp_read.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                let frame = portforward_data_frame(data_channel, &buf[..n]);
                                if out_tx.send(Message::Binary(frame)).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
            Err(e) => {
                error!("Port-forward failed to connect to {}: {}", target, e);
                let message = format!("Failed to connect to {}: {}", target, e);
                let frame = portforward_data_frame(error_channel, message.as_bytes());
                let _ = out_tx.send(Message::Binary(frame)).await;
            }
        }
    }

    loop {
        tokio::select! {
            message = ws_rx.next() => match message {
                Some(Ok(Message::Binary(data))) => {
                    let Some((channel, payload)) = data.split_first() else {
                        continue;
                    };
                    if let Some(tcp_write) = tcp_writers.get_mut(channel) {
                        if !payload.is_empty() && tcp_write.write_all(payload).await.is_err() {
                            tcp_writers.remove(channel);
                        }
                    }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => {}
            },
            finished = readers.join_next(), if !readers.is_empty() => {
                if finished.is_some() && readers.is_empty() {
                    break;
                }
            }
        }
    }

    readers.abort_all();
    drop(out_tx);
    let _ = writer.await;
}

#[cfg(test)]
mod portforward_tests {
    use super::*;
    use axum::extract::ws::WebSocketUpgrade;
    use axum::routing::get;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::Message as ClientMessage;

    async fn serve_portforward(ports: Vec<u16>) -> std::net::SocketAddr {
        let app = axum::Router::new().route(
            "/pf",
            get(move |ws: WebSocketUpgrade| {
                let ports = ports.clone();
                async move {
                    ws.protocols(["v4.channel.k8s.io"])
                        .on_upgrade(move |socket| async move {
                            run_portforward(socket, "127.0.0.1", &ports).await
                        })
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        addr
    }

    async fn next_binary<S>(ws: &mut S) -> Vec<u8>
    where
        S: futures::Stream<Item = Result<ClientMessage, tokio_tungstenite::tungstenite::Error>>
            + Unpin,
    {
        loop {
            match ws.next().await.unwrap().unwrap() {
                ClientMessage::Binary(data) => return data,
                ClientMessage::Close(_) => panic!("closed"),
                _ => {}
            }
        }
    }

    #[test]
    fn header_frame_encodes_port_little_endian() {
        assert_eq!(portforward_header_frame(2, 0x1234), vec![2, 0x34, 0x12]);
    }

    #[test]
    fn data_frame_prefixes_channel() {
        assert_eq!(portforward_data_frame(4, b"ab"), vec![4, b'a', b'b']);
    }

    #[tokio::test]
    async fn forwards_data_both_ways_on_channel_pairs() {
        let echo_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ports = vec![
            echo_a.local_addr().unwrap().port(),
            echo_b.local_addr().unwrap().port(),
        ];
        for listener in [echo_a, echo_b] {
            tokio::spawn(async move {
                let (mut conn, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 64];
                loop {
                    let n = conn.read(&mut buf).await.unwrap_or(0);
                    if n == 0 || conn.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }

        let addr = serve_portforward(ports.clone()).await;
        let (mut ws, response) = connect_async(format!("ws://{}/pf", addr)).await.unwrap();
        drop(response);

        let mut headers = Vec::new();
        for _ in 0..4 {
            headers.push(next_binary(&mut ws).await);
        }
        headers.sort();
        let mut expected = Vec::new();
        for (i, port) in ports.iter().enumerate() {
            expected.push(portforward_header_frame((i * 2) as u8, *port));
            expected.push(portforward_header_frame((i * 2 + 1) as u8, *port));
        }
        expected.sort();
        assert_eq!(headers, expected);

        ws.send(ClientMessage::Binary(portforward_data_frame(0, b"one")))
            .await
            .unwrap();
        ws.send(ClientMessage::Binary(portforward_data_frame(2, b"two")))
            .await
            .unwrap();
        let mut replies = vec![next_binary(&mut ws).await, next_binary(&mut ws).await];
        replies.sort();
        assert_eq!(
            replies,
            vec![
                portforward_data_frame(0, b"one"),
                portforward_data_frame(2, b"two")
            ]
        );
    }

    #[tokio::test]
    async fn reports_connect_failure_on_error_channel() {
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = closed.local_addr().unwrap().port();
        drop(closed);

        let addr = serve_portforward(vec![port]).await;
        let (mut ws, _) = connect_async(format!("ws://{}/pf", addr)).await.unwrap();

        assert_eq!(
            next_binary(&mut ws).await,
            portforward_header_frame(0, port)
        );
        assert_eq!(
            next_binary(&mut ws).await,
            portforward_header_frame(1, port)
        );
        let error = next_binary(&mut ws).await;
        assert_eq!(error[0], 1);
        assert!(String::from_utf8_lossy(&error[1..]).contains("Failed to connect"));
    }

    #[tokio::test]
    async fn closes_when_target_closes() {
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = target.local_addr().unwrap().port();
        tokio::spawn(async move {
            let (mut conn, _) = target.accept().await.unwrap();
            conn.write_all(b"hi").await.unwrap();
        });

        let addr = serve_portforward(vec![port]).await;
        let (mut ws, _) = connect_async(format!("ws://{}/pf", addr)).await.unwrap();

        assert_eq!(
            next_binary(&mut ws).await,
            portforward_header_frame(0, port)
        );
        assert_eq!(
            next_binary(&mut ws).await,
            portforward_header_frame(1, port)
        );

        let mut data = Vec::new();
        loop {
            match ws.next().await {
                Some(Ok(ClientMessage::Binary(frame))) if frame[0] == 0 => {
                    data.extend_from_slice(&frame[1..]);
                }
                Some(Ok(ClientMessage::Close(_))) | Some(Err(_)) | None => break,
                _ => {}
            }
        }
        assert_eq!(data, b"hi");
    }
}

#[cfg(test)]
mod kubelet_proxy_tests {
    use super::*;
    use axum::extract::ws::WebSocketUpgrade;
    use axum::routing::get;
    use tokio_tungstenite::tungstenite::Message as T;

    #[test]
    fn the_path_carries_the_command() {
        let pod: Pod = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "web", "namespace": "shop"}
        }))
        .unwrap();
        let command = ["sh", "-c", "echo a b; exit 3"].map(String::from);
        assert_eq!(
            kubelet_stream_path("exec", &pod, "httpd", &command, true, false),
            "/exec/shop/web/httpd?command=sh&command=-c&command=echo+a+b%3B+exit+3&stdin=true&tty=false"
        );
    }

    /// A kubelet stand-in: stdin comes back as stdout, then a status.
    async fn echo_kubelet(listener: tokio::net::TcpListener) {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
        while let Some(Ok(T::Binary(mut frame))) = ws.next().await {
            if frame == [255, 0] {
                break;
            }
            frame[0] = 1;
            ws.send(T::Binary(frame)).await.unwrap();
        }
        let status = b"\x03{\"metadata\":{},\"status\":\"Success\"}".to_vec();
        ws.send(T::Binary(status)).await.unwrap();
        let _ = ws.close(None).await;
    }

    async fn frames_of_a_client(is_v1: bool) -> Vec<Vec<u8>> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let kubelet = listener.local_addr().unwrap();
        tokio::spawn(echo_kubelet(listener));
        let app = axum::Router::new().route(
            "/",
            get(move |ws: WebSocketUpgrade| async move {
                let tcp = tokio::net::TcpStream::connect(kubelet).await.unwrap();
                let node = open_websocket(Box::new(tcp), &kubelet.to_string(), "/exec")
                    .await
                    .unwrap();
                ws.on_upgrade(move |socket| pass_on(socket, node, is_v1))
            }),
        );
        let front = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = front.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(front, app).await.unwrap() });

        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{address}/"))
            .await
            .unwrap();
        ws.send(T::Binary(b"\0hi".to_vec())).await.unwrap();
        ws.send(T::Binary(vec![255, 0])).await.unwrap();
        let mut frames = Vec::new();
        while let Some(Ok(message)) = ws.next().await {
            if let T::Binary(frame) = message {
                frames.push(frame);
            }
        }
        frames
    }

    #[tokio::test]
    async fn frames_go_both_ways() {
        let frames = frames_of_a_client(false).await;
        assert_eq!(frames[0], b"\x01hi");
        assert!(is_success(&frames[1]));
    }

    #[tokio::test]
    async fn a_v1_client_gets_no_success_status() {
        assert_eq!(frames_of_a_client(true).await, [b"\x01hi"]);
    }
}
