use super::*;
use rusternetes_common::resources::{
    endpointslice::EndpointConditions,
    pod::{PodCondition, PodStatus},
    service::{ServicePort, ServiceSpec},
    EndpointAddress, EndpointPort, EndpointSlice, EndpointSubset, Endpoints, Pod, Service,
    ServiceType,
};
use rusternetes_storage::StorageBackend;
use std::collections::HashMap;
use wire::{name, number, put_name, put_u16, Data, A, AAAA, CNAME, NXDOMAIN, PTR, SOA, SRV, TXT};

fn service(name: &str, ip: &str) -> Service {
    Service::new(
        name,
        ServiceSpec {
            cluster_ip: Some(ip.into()),
            ports: vec![ServicePort {
                name: Some("http".into()),
                port: 80,
                target_port: Some(rusternetes_common::resources::IntOrString::Int(8080)),
                protocol: Some("TCP".into()),
                node_port: None,
                app_protocol: None,
            }],
            ..Default::default()
        },
    )
}

fn endpoints() -> Endpoints {
    let address = |ip: &str, hostname: Option<&str>| EndpointAddress {
        ip: ip.into(),
        hostname: hostname.map(str::to_owned),
        node_name: None,
        target_ref: None,
    };
    Endpoints::new(
        "web",
        vec![EndpointSubset {
            addresses: Some(vec![
                address("10.85.0.2", Some("web-0")),
                address("10.85.0.3", None),
            ]),
            not_ready_addresses: Some(vec![address("10.85.0.4", Some("web-2"))]),
            ports: Some(vec![EndpointPort {
                name: Some("http".into()),
                port: 8080,
                protocol: Some("TCP".into()),
                app_protocol: None,
            }]),
        }],
    )
}

fn fixtures() -> Records {
    let mut pod = Pod::new("web-0", Default::default());
    pod.status = Some(PodStatus {
        pod_ip: Some("10.85.0.2".into()),
        ..Default::default()
    });
    let mut alias = service("alias", "");
    alias.spec.service_type = Some(ServiceType::ExternalName);
    alias.spec.external_name = Some("example.org.".into());
    let mut dns = service("kube-dns", "10.96.0.10");
    dns.metadata.namespace = Some("kube-system".into());
    Records::build(
        DOMAIN,
        vec![
            service("kubernetes", "10.96.0.1"),
            service("web", "None"),
            alias,
            dns,
        ],
        vec![endpoints()],
        vec![],
        vec![pod],
    )
}

#[test]
fn records_cover_service_and_pod_discovery() {
    let records = fixtures();
    let address = |ip: &str| Data::Address(ip.parse().unwrap());
    let cases = [
        (
            "kubernetes.default.svc.cluster.local",
            A,
            vec![address("10.96.0.1")],
        ),
        (
            "web.default.svc.cluster.local",
            A,
            vec![address("10.85.0.2"), address("10.85.0.3")],
        ),
        (
            "web-0.web.default.svc.cluster.local",
            A,
            vec![address("10.85.0.2")],
        ),
        (
            "10-85-0-2.web.default.svc.cluster.local",
            A,
            vec![address("10.85.0.2")],
        ),
        (
            "10-85-0-2.default.pod.cluster.local",
            A,
            vec![address("10.85.0.2")],
        ),
        (
            "alias.default.svc.cluster.local",
            A,
            vec![Data::Cname("example.org".into())],
        ),
        (
            "alias.default.svc.cluster.local",
            CNAME,
            vec![Data::Cname("example.org".into())],
        ),
        (
            "1.0.96.10.in-addr.arpa",
            PTR,
            vec![Data::Ptr("kubernetes.default.svc.cluster.local".into())],
        ),
        (
            "2.0.85.10.in-addr.arpa",
            PTR,
            vec![Data::Ptr("web-0.web.default.svc.cluster.local".into())],
        ),
        ("dns-version.cluster.local", TXT, vec![Data::Txt("1.1.0")]),
        ("ns.dns.cluster.local", A, vec![address("10.96.0.10")]),
    ];
    for (name, kind, expected) in cases {
        let reply = records.answer(name, kind).unwrap();
        let actual = reply
            .answers
            .into_iter()
            .map(|(_, data)| data.clone())
            .collect::<Vec<_>>();

        assert_eq!(actual, expected, "{name}");
    }
    for (name, code) in [
        ("kubernetes.default.svc.cluster.local", wire::NOERROR),
        ("default.svc.cluster.local", wire::NOERROR),
        ("missing.default.svc.cluster.local", NXDOMAIN),
        ("web-2.web.default.svc.cluster.local", NXDOMAIN),
    ] {
        let reply = records.answer(name, AAAA).unwrap();

        assert!(reply.authoritative);
        assert_eq!(reply.code, code, "{name}");
        assert!(reply.answers.is_empty());
        assert_eq!(reply.authority[0].1.kind(), SOA);
    }
    assert!(records.answer("2.0.0.127.in-addr.arpa", PTR).is_none());
    assert!(records.answer("notcluster.local", A).is_none());
}

#[test]
fn srv_points_to_named_endpoints_and_includes_addresses() {
    let records = fixtures();
    let cases = [
        (
            "_http._tcp.kubernetes.default.svc.cluster.local",
            80,
            vec!["kubernetes.default.svc.cluster.local"],
        ),
        (
            "_http._tcp.web.default.svc.cluster.local",
            8080,
            vec![
                "10-85-0-3.web.default.svc.cluster.local",
                "web-0.web.default.svc.cluster.local",
            ],
        ),
    ];

    for (name, port, targets) in cases {
        let reply = records.answer(name, SRV).unwrap();

        assert_eq!(reply.answers.len(), targets.len());
        assert_eq!(reply.additional.len(), targets.len());
        for ((_, record), target) in reply.answers.into_iter().zip(targets) {
            assert_eq!(*record, Data::Srv(port, target.into()));
            assert!(reply
                .additional
                .iter()
                .any(|(owner, data)| *owner == target && data.kind() == A));
        }
    }
}

#[test]
fn endpoint_slices_control_readiness_and_support_ipv6() {
    let mut slice = EndpointSlice::from_endpoints(&endpoints()).remove(0);
    slice.address_type = "IPv6".into();
    slice.endpoints.truncate(1);
    slice.endpoints[0].addresses = vec!["2001:db8::2".into()];
    slice.endpoints[0].conditions = Some(EndpointConditions {
        ready: Some(false),
        serving: Some(false),
        terminating: Some(false),
    });
    let fqdn = "web.default.svc.cluster.local";
    let mut web = service("web", "None");
    let blocked = Records::build(
        DOMAIN,
        vec![web.clone()],
        vec![endpoints()],
        vec![slice.clone()],
        vec![],
    );
    assert_eq!(blocked.answer(fqdn, A).unwrap().code, NXDOMAIN);

    web.spec.publish_not_ready_addresses = Some(true);
    let records = Records::build(DOMAIN, vec![web], vec![], vec![slice], vec![]);
    let reply = records.answer(fqdn, AAAA).unwrap();

    assert_eq!(
        reply.answers[0].1,
        &Data::Address("2001:db8::2".parse().unwrap())
    );
}

#[test]
fn ready_selector_pods_supply_records_before_endpoints_exist() {
    let selector = HashMap::from([("app".into(), "web".into())]);
    let mut web = service("web", "None");
    web.spec.selector = Some(selector.clone());
    let mut pod = Pod::new("example", Default::default());
    pod.metadata.labels = Some(selector);
    let spec = pod.spec.as_mut().unwrap();
    spec.subdomain = Some("web".into());
    spec.hostname = Some("custom".into());
    pod.status = Some(PodStatus {
        pod_ip: Some("10.85.0.2".into()),
        conditions: Some(vec![PodCondition {
            condition_type: "Ready".into(),
            status: "True".into(),
            reason: None,
            message: None,
            last_transition_time: None,
            observed_generation: None,
        }]),
        ..Default::default()
    });

    let records = Records::build(DOMAIN, vec![web], vec![], vec![], vec![pod]);

    let reply = records
        .answer("custom.web.default.svc.cluster.local", A)
        .unwrap();
    assert_eq!(
        reply.answers[0].1,
        &Data::Address("10.85.0.2".parse().unwrap())
    );
}

#[tokio::test]
async fn bootstrap_publishes_both_protocols_and_repairs_endpoints() {
    let storage = StorageBackend::new_memory();
    let dns = "10.96.0.10".parse().unwrap();
    let first = "192.168.122.2".parse().unwrap();
    let next = "192.168.122.3".parse().unwrap();
    let key = "/registry/services/kube-system/kube-dns";
    bootstrap::reconcile(&storage, dns, first, 10053)
        .await
        .unwrap();
    let before: Service = storage.get(key).await.unwrap();
    bootstrap::reconcile(&storage, dns, next, 1053)
        .await
        .unwrap();
    let after: Service = storage.get(key).await.unwrap();
    let ep: Endpoints = storage
        .get("/registry/endpoints/kube-system/kube-dns")
        .await
        .unwrap();
    let slice: EndpointSlice = storage
        .get("/registry/endpointslices/kube-system/kube-dns")
        .await
        .unwrap();

    assert_eq!(before.metadata.uid, after.metadata.uid);
    assert_eq!(after.spec.cluster_ip.as_deref(), Some("10.96.0.10"));
    assert_eq!(
        ep.subsets[0].addresses.as_ref().unwrap()[0].ip,
        next.to_string()
    );
    assert_eq!(slice.endpoints[0].addresses, [next.to_string()]);
    assert_eq!(after.spec.ports.len(), 2);
    for (i, proto) in ["UDP", "TCP"].into_iter().enumerate() {
        assert_eq!(after.spec.ports[i].port, 53);
        assert_eq!(after.spec.ports[i].protocol.as_deref(), Some(proto));
        assert_eq!(slice.ports[i].port, Some(1053));
        assert_eq!(slice.ports[i].protocol.as_deref(), Some(proto));
    }
    assert!(
        bootstrap::reconcile(&storage, dns, Ipv4Addr::LOCALHOST, 1053)
            .await
            .is_err()
    );
}

fn packet(name: &str, kind: u16, edns: bool) -> Vec<u8> {
    let mut packet = vec![0x12, 0x34, 1, 0, 0, 1, 0, 0, 0, 0, 0, edns as u8];
    put_name(&mut packet, name);
    put_u16(&mut packet, kind);
    put_u16(&mut packet, IN);
    if edns {
        // EDNS0 with a padding option and a 4096-byte advertised buffer.
        packet.extend([0, 0, 41, 16, 0, 0, 0, 0, 0, 0, 5, 0, 12, 0, 1, 0]);
    }
    packet
}

async fn udp_query(addr: SocketAddr, packet: &[u8]) -> Vec<u8> {
    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    client.connect(addr).await.unwrap();
    client.send(packet).await.unwrap();
    let mut reply = vec![0; 4096];
    let n = timeout(Duration::from_secs(3), client.recv(&mut reply))
        .await
        .unwrap()
        .unwrap();
    reply.truncate(n);
    reply
}

#[tokio::test]
async fn serves_udp_edns_and_multiple_tcp_queries() {
    // A connected UDP client must receive the response from the exact IP it
    // queried, even when it shares a network with another local address.
    let (udp, tcp) = bind("127.0.0.2:0".parse().unwrap()).await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let task = tokio::spawn(serve(udp, tcp, Arc::new(Server::new(fixtures(), vec![]))));
    let fqdn = "Kubernetes.Default.svc.cluster.local";
    let mut stream = TcpStream::connect(addr).await.unwrap();

    let reply = udp_query(addr, &packet(fqdn, A, true)).await;
    let mut pos = HEADER;
    assert_eq!(name(&reply, &mut pos).as_deref(), Some(fqdn));
    assert_eq!(number(&reply, 2).unwrap() & 0x840f, 0x8400);
    assert_eq!(number(&reply, 6), Some(1));
    assert_eq!(number(&reply, 10), Some(1));
    assert_eq!(&reply[pos + 16..pos + 20], &[10, 96, 0, 1]);

    for (name, rcode) in [(fqdn, 0), ("missing.default.svc.cluster.local", 3)] {
        write_frame(&mut stream, &packet(name, AAAA, false))
            .await
            .unwrap();
        let reply = timeout(Duration::from_secs(3), read_frame(&mut stream))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(number(&reply, 2).unwrap() & 15, rcode);
        assert_eq!(number(&reply, 6), Some(0));
        assert_eq!(number(&reply, 8), Some(1));
    }
    task.abort();
}

#[tokio::test]
async fn forwards_queries_and_replies_unchanged_on_both_transports() {
    let query = packet("www.example.org", A, true);
    let (up_udp, up_tcp) = bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let upstream = up_tcp.local_addr().unwrap();
    let parse = Query::parse(&query).unwrap();
    let expected = Reply {
        answers: vec![(
            "www.example.org",
            &Data::Address("192.0.2.42".parse().unwrap()),
        )],
        ..Default::default()
    }
    .encode(&parse, true);
    let mock = tokio::spawn({
        let query = query.clone();
        let expected = expected.clone();
        async move {
            let mut buf = [0; 512];
            let (len, peer) = up_udp.recv_from(&mut buf).await.unwrap();
            assert_eq!(&buf[..len], query.as_slice());
            let mut wrong_id = expected.clone();
            wrong_id[0] ^= 1;
            up_udp.send_to(&wrong_id, peer).await.unwrap();
            up_udp.send_to(&expected, peer).await.unwrap();
            let (mut conn, _) = up_tcp.accept().await.unwrap();
            assert_eq!(read_frame(&mut conn).await.unwrap(), query);
            write_frame(&mut conn, &expected).await.unwrap();
        }
    });
    let (udp, tcp) = bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let task = tokio::spawn(serve(
        udp,
        tcp,
        Arc::new(Server::new(fixtures(), vec![upstream])),
    ));

    assert_eq!(udp_query(addr, &query).await, expected);
    let mut client = TcpStream::connect(addr).await.unwrap();
    write_frame(&mut client, &query).await.unwrap();
    assert_eq!(
        timeout(Duration::from_secs(3), read_frame(&mut client))
            .await
            .unwrap()
            .unwrap(),
        expected
    );
    mock.await.unwrap();
    task.abort();
}

#[test]
fn limits_udp_answers_and_rejects_bad_compression() {
    let owner = "web.default.svc.cluster.local";
    let mut request = packet(owner, A, false);
    let parse = Query::parse(&request).unwrap();
    let data = Data::Address("192.0.2.1".parse().unwrap());
    let reply = Reply {
        answers: vec![(owner, &data); 100],
        ..Default::default()
    };
    let udp = reply.encode(&parse, false);
    let mut pos = HEADER;

    assert_eq!(number(&udp, 4), Some(1));
    assert_eq!(number(&udp, 6), Some(0));
    assert_eq!(name(&udp, &mut pos).as_deref(), Some(owner));
    assert_ne!(number(&udp, 2).unwrap() & 0x0200, 0);
    assert_eq!(number(&reply.encode(&parse, true), 6), Some(100));

    request[HEADER..HEADER + 2].copy_from_slice(&[0xc0, HEADER as u8]);
    assert!(Query::parse(&request).is_none());
    assert_eq!(
        wire::format_error(&request).unwrap()[3],
        wire::FORMERR as u8
    );
}
