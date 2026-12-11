//! Embedded service discovery and forwarding for the single-node binary.

mod bootstrap;
mod records;
mod wire;

use anyhow::{ensure, Context, Result};
use records::Records;
use rusternetes_storage::Storage;
use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    task::JoinSet,
    time::{interval, timeout, MissedTickBehavior},
};
use tracing::{debug, info, warn};
use wire::{Query, Reply, BADVERS, HEADER, IN, NOTIMP, REFUSED, SERVFAIL};

pub(crate) const DOMAIN: &str = "cluster.local";
const REFRESH: Duration = Duration::from_secs(2);
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(2);
const TCP_IDLE: Duration = Duration::from_secs(10);
const MAX_UDP_IN_FLIGHT: usize = 256;
const MAX_TCP_CONNECTIONS: usize = 64;

pub(crate) async fn start(
    storage: Arc<impl Storage + 'static>,
    addr: SocketAddrV4,
    cluster_ip: Ipv4Addr,
    node_name: String,
) -> Result<()> {
    ensure!(addr.port() != 0, "The DNS listen port must not be zero");
    ensure!(
        bootstrap::usable_ipv4(&cluster_ip) && cluster_ip != Ipv4Addr::new(10, 96, 0, 1),
        "Expected a usable IPv4 ClusterIP for embedded DNS"
    );
    let node_ip = if addr.ip().is_unspecified() {
        bootstrap::node_ipv4(storage.as_ref(), &node_name).await?
    } else {
        *addr.ip()
    };
    let addr = SocketAddrV4::new(node_ip, addr.port());
    // A wildcard UDP socket can reply from the bridge IP instead of the node
    // IP. Conntrack then cannot undo the DNAT, and pod resolvers discard it.
    let (udp, tcp) = bind(addr.into()).await?;

    // Publish before the API server restores its ClusterIP allocations.
    bootstrap::reconcile(storage.as_ref(), cluster_ip, node_ip, addr.port()).await?;
    let state = Arc::new(Server::new(
        Records::load(storage.as_ref(), DOMAIN).await?,
        upstreams(cluster_ip, node_ip, addr.port()),
    ));

    tokio::spawn({
        let state = state.clone();
        async move {
            let mut tick = interval(REFRESH);
            tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
            tick.tick().await; // The first snapshot is already loaded.
            loop {
                tick.tick().await;
                if let Err(e) =
                    bootstrap::reconcile(storage.as_ref(), cluster_ip, node_ip, addr.port()).await
                {
                    warn!("Could not reconcile kube-dns: {e:#}");
                }
                match Records::load(storage.as_ref(), DOMAIN).await {
                    Ok(next) => {
                        // Keep the last good snapshot if a refresh fails.
                        *state.records.write().unwrap() = Arc::new(next);
                    }
                    Err(e) => warn!("Could not refresh embedded DNS snapshot: {e:#}"),
                }
            }
        }
    });
    tokio::spawn(async move {
        if let Err(e) = serve(udp, tcp, state).await {
            tracing::error!("Embedded DNS listener stopped: {e}");
        }
    });
    info!(
        "Embedded DNS listening on {addr}, Service {cluster_ip}:53 -> {node_ip}:{}",
        addr.port()
    );
    Ok(())
}

async fn bind(addr: SocketAddr) -> Result<(UdpSocket, TcpListener)> {
    let tcp = TcpListener::bind(addr)
        .await
        .with_context(|| format!("Could not bind embedded DNS TCP listener to {addr}"))?;
    let udp = UdpSocket::bind(tcp.local_addr()?)
        .await
        .with_context(|| format!("Could not bind embedded DNS UDP listener to {addr}"))?;
    Ok((udp, tcp))
}

fn upstreams(cluster_ip: Ipv4Addr, node_ip: Ipv4Addr, port: u16) -> Vec<SocketAddr> {
    let real = std::fs::read_to_string("/run/systemd/resolve/resolv.conf").unwrap_or_default();
    let host = std::fs::read_to_string("/etc/resolv.conf").unwrap_or_default();
    let nameservers = |content: &str| {
        content
            .lines()
            .filter_map(|line| {
                let mut words = line.split_whitespace();
                if words.next()? != "nameserver" {
                    return None;
                }
                Some(words.next()?.parse::<IpAddr>().ok()?.to_canonical())
            })
            .collect::<Vec<_>>()
    };

    let mut valid = Vec::new();
    for ip in nameservers(&real)
        .into_iter()
        .filter(|ip| !ip.is_loopback())
        .chain(nameservers(&host))
    {
        if ip.is_unspecified()
            || ip == IpAddr::V4(cluster_ip)
            || (port == 53 && (ip.is_loopback() || ip == IpAddr::V4(node_ip)))
        {
            continue;
        }
        let addr = SocketAddr::new(ip, 53);
        if !valid.contains(&addr) {
            valid.push(addr);
        }
    }
    valid
}

struct Server {
    records: RwLock<Arc<Records>>,
    upstreams: Vec<SocketAddr>,
}

impl Server {
    fn new(records: Records, upstreams: Vec<SocketAddr>) -> Self {
        Self {
            records: RwLock::new(Arc::new(records)),
            upstreams,
        }
    }

    async fn respond(&self, packet: &[u8], tcp: bool) -> Option<Vec<u8>> {
        let Some(query) = Query::parse(packet) else {
            return wire::format_error(packet);
        };
        let reject = |code| {
            Reply {
                code,
                ..Default::default()
            }
            .encode(&query, tcp)
        };
        if query.opcode() != 0 {
            return Some(reject(NOTIMP));
        }
        if query.edns_version != 0 {
            return Some(reject(BADVERS));
        }
        let name = query.question.name.to_ascii_lowercase();
        {
            let snapshot = self.records.read().unwrap().clone();
            if let Some(reply) = snapshot.answer(&name, query.question.kind) {
                return Some(
                    if query.question.class == IN || query.question.class == wire::ANY {
                        reply.encode(&query, tcp)
                    } else {
                        reject(REFUSED)
                    },
                );
            }
        }

        let mut last_failure = None;
        for upstream in &self.upstreams {
            let result = timeout(UPSTREAM_TIMEOUT, async {
                if tcp {
                    forward_tcp(*upstream, packet, &query).await
                } else {
                    forward_udp(*upstream, packet, &query).await
                }
            })
            .await;
            if let Ok(Ok(response)) = result {
                match wire::number(&response, 2).map(|flags| flags & 15) {
                    Some(SERVFAIL | REFUSED) => last_failure = Some(response),
                    _ => return Some(response),
                }
            }
        }
        Some(last_failure.unwrap_or_else(|| reject(SERVFAIL)))
    }
}

async fn serve(udp: UdpSocket, tcp: TcpListener, state: Arc<Server>) -> io::Result<()> {
    let udp = Arc::new(udp);
    let mut packet = vec![0u8; u16::MAX as usize];
    let mut datagrams = JoinSet::new();
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            received = udp.recv_from(&mut packet) => {
                let (received, peer) = received?;
                if datagrams.len() >= MAX_UDP_IN_FLIGHT {
                    continue;
                }
                let (socket, state, packet) = (udp.clone(), state.clone(), packet[..received].to_vec());
                datagrams.spawn(async move {
                    if let Some(reply) = state.respond(&packet, false).await {
                        if let Err(e) = socket.send_to(&reply, peer).await {
                            debug!("Embedded DNS UDP reply failed: {e}");
                        }
                    }
                });
            }
            incoming = tcp.accept() => {
                match incoming {
                    Ok((stream, _)) if connections.len() < MAX_TCP_CONNECTIONS => {
                        let state = state.clone();
                        connections.spawn(async move {
                            if let Err(e) = serve_tcp(stream, state).await {
                                debug!("Embedded DNS TCP connection ended: {e}");
                            }
                        });
                    }
                    Ok(_) => {}
                    Err(e) => debug!("Embedded DNS could not accept TCP connection: {e}"),
                }
            }
            _ = datagrams.join_next(), if !datagrams.is_empty() => {}
            _ = connections.join_next(), if !connections.is_empty() => {}
        }
    }
}

async fn serve_tcp(mut stream: TcpStream, state: Arc<Server>) -> io::Result<()> {
    loop {
        let packet = timeout(TCP_IDLE, read_frame(&mut stream)).await??;
        if let Some(reply) = state.respond(&packet, true).await {
            timeout(TCP_IDLE, write_frame(&mut stream, &reply)).await??;
        }
    }
}

async fn read_frame(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let size = stream.read_u16().await? as usize;
    if size < HEADER {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Short DNS frame",
        ));
    }
    let mut packet = vec![0; size];
    stream.read_exact(&mut packet).await?;
    Ok(packet)
}

async fn write_frame(stream: &mut TcpStream, packet: &[u8]) -> io::Result<()> {
    let len = packet.len().try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "DNS response exceeds TCP frame size",
        )
    })?;
    stream.write_u16(len).await?;
    stream.write_all(packet).await
}

async fn forward_tcp(upstream: SocketAddr, packet: &[u8], query: &Query) -> io::Result<Vec<u8>> {
    let mut conn = TcpStream::connect(upstream).await?;
    write_frame(&mut conn, packet).await?;
    let response = read_frame(&mut conn).await?;
    if query.matches_response(&response) {
        Ok(response)
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Mismatched upstream DNS response",
        ))
    }
}

async fn forward_udp(upstream: SocketAddr, packet: &[u8], query: &Query) -> io::Result<Vec<u8>> {
    let socket = UdpSocket::bind(if upstream.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    })
    .await?;
    socket.connect(upstream).await?;
    socket.send(packet).await?;
    // Receive an entire datagram; do not silently slice an oversized reply.
    let mut reply = vec![0; u16::MAX as usize];
    loop {
        let received = socket.recv(&mut reply).await?;
        if query.matches_response(&reply[..received]) {
            if received > query.udp_limit() {
                let mut truncated = Reply::default().encode(query, false);
                truncated[2] |= 0x02; // TC: retry over TCP.
                return Ok(truncated);
            }
            reply.truncate(received);
            return Ok(reply);
        }
    }
}

#[cfg(test)]
mod tests;
