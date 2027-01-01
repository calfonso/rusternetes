use super::{cri_proto as p, *};
use futures::StreamExt;
use std::sync::{Arc, Mutex};
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::codegen::*;
use tonic::{Request, Response, Status};

const NAME: &str = "io.rustershift.container.name";
const NOW: i64 = 1_700_000_000_000_000_000;

#[derive(Default)]
struct MockState {
    sandbox: Option<p::PodSandbox>,
    container: Option<p::Container>,
    pulled: bool,
    log_path: String,
    expected_namespace_options: Option<p::NamespaceOption>,
}

#[derive(Clone)]
struct Mock<const IMAGE: bool>(Arc<Mutex<MockState>>);

impl<const IMAGE: bool> tonic::server::NamedService for Mock<IMAGE> {
    const NAME: &'static str = if IMAGE {
        "runtime.v1.ImageService"
    } else {
        "runtime.v1.RuntimeService"
    };
}

impl<const IMAGE: bool> Service<http::Request<tonic::body::BoxBody>> for Mock<IMAGE> {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let mock = self.0.clone();

        macro_rules! rpc {
            ($request:ty => $response:ty, |$state:ident, $input:ident| $body:block) => {{
                struct Handler(Arc<Mutex<MockState>>);
                impl tonic::server::UnaryService<$request> for Handler {
                    type Response = $response;
                    type Future = BoxFuture<Response<Self::Response>, Status>;

                    fn call(&mut self, req: Request<$request>) -> Self::Future {
                        let state = self.0.clone();
                        Box::pin(async move {
                            let mut guard = state.lock().unwrap();
                            let $state = &mut *guard;
                            let $input = req.into_inner();
                            let response: Result<$response, Status> = $body;
                            response.map(Response::new)
                        })
                    }
                }

                tonic::server::Grpc::new(tonic::codec::ProstCodec::default())
                    .unary(Handler(mock), req)
                    .await
            }};
        }
        // Keep full method paths here so a typo in the client cannot pass.
        Box::pin(async move {
            let response = match req.uri().path() {
                "/runtime.v1.RuntimeService/Version" => {
                    rpc!(p::VersionRequest => p::VersionResponse, |_s, input| {
                        assert_eq!(input.version, "0.1.0");
                        Ok(p::VersionResponse {
                            runtime_name: "cri-o".into(),
                            runtime_version: "1.34.0".into(),
                            runtime_api_version: "v1".into(),
                        })
                    })
                }
                "/runtime.v1.ImageService/PullImage" => {
                    rpc!(p::PullImageRequest => p::PullImageResponse, |s, input| {
                        assert_eq!(input.image.unwrap().image, "quay.io/fedora/fedora:latest");
                        s.pulled = true;
                        Ok(p::PullImageResponse { image_ref: "sha256:fedora".into() })
                    })
                }
                "/runtime.v1.ImageService/ImageStatus" => {
                    rpc!(p::ImageStatusRequest => p::ImageStatusResponse, |s, input| {
                        assert_eq!(input.image.unwrap().image, "quay.io/fedora/fedora:latest");
                        Ok(p::ImageStatusResponse { image: s.pulled.then(|| p::Image {
                            id: "sha256:fedora".into(),
                            uid: Some(p::Int64Value { value: 1234 }),
                            username: String::new(),
                        }) })
                    })
                }
                "/runtime.v1.RuntimeService/RunPodSandbox" => {
                    rpc!(p::RunPodSandboxRequest => p::SandboxId, |s, input| {
                        assert!(s.sandbox.is_none());
                    let config = input.config.unwrap();
                        assert_eq!(config.hostname, "my-web");
                        assert_eq!(config.log_directory, "/var/log/pods/demo_web_pod-uid");
                        assert_eq!(config.dns_config.unwrap().servers, ["10.96.0.10"]);
                        assert_eq!(config.port_mappings, [p::PortMapping {
                            protocol: 1,
                            container_port: 80,
                            host_port: 8080,
                            host_ip: "127.0.0.1".into(),
                        }]);
                        assert_eq!(config.labels[NAME], "demo_web_pause");
                        assert_eq!(
                            config.annotations.get("k8s.v1.cni.cncf.io/networks").map(String::as_str),
                            Some("default/bridge-conf")
                        );
                        let metadata = config.metadata.unwrap();
                        assert_eq!(metadata.name, "web");
                        assert_eq!(metadata.uid, "pod-uid");
                        assert_eq!(metadata.namespace, "demo");
                        assert_eq!(metadata.attempt, 0);
                        let linux = config.linux.unwrap();
                        assert_eq!(linux.sysctls["net.ipv4.ip_forward"], "1");
                        let security = linux.security_context.unwrap();
                        assert_eq!(security.namespace_options.as_ref().unwrap().pid, 0);
                        assert_eq!(security.supplemental_groups, [4000]);
                        assert_eq!(security.selinux_options.unwrap().level, "s0");
                        assert_eq!(security.seccomp.unwrap().profile_type, 0);
                        s.expected_namespace_options = security.namespace_options;
                        s.sandbox = Some(p::PodSandbox {
                            id: "sandbox-id".into(),
                            metadata: Some(metadata),
                            labels: config.labels,
                            annotations: config.annotations,
                            created_at: NOW,
                            state: 0,
                        });
                        Ok(p::SandboxId { pod_sandbox_id: "sandbox-id".into() })
                    })
                }
                "/runtime.v1.RuntimeService/ListPodSandbox" => {
                    rpc!(p::ListPodSandboxRequest => p::ListPodSandboxResponse, |s, input| {
                        Ok(p::ListPodSandboxResponse { items: s.sandbox.iter().filter(|sb| {
                            input.filter.as_ref().is_none_or(|f| {
                                (f.id.is_empty() || f.id == sb.id)
                                    && f.label_selector.iter().all(|(k, v)| sb.labels.get(k) == Some(v))
                            })
                        }).cloned().collect() })
                    })
                }
                "/runtime.v1.RuntimeService/PodSandboxStatus" => {
                    rpc!(p::SandboxId => p::PodSandboxStatusResponse, |s, input| {
                        let sb = s.sandbox.as_ref().filter(|sb| sb.id == input.pod_sandbox_id)
                            .ok_or_else(|| Status::not_found("sandbox"))?;
                        Ok(p::PodSandboxStatusResponse { status: Some(p::PodSandboxStatus {
                            id: sb.id.clone(),
                            state: sb.state,
                            created_at: sb.created_at,
                            network: Some(p::PodSandboxNetworkStatus {
                                ip: "10.88.0.2".into(),
                                additional_ips: vec![p::PodIp {
                                    ip: "10.10.0.20".into(),
                                }],
                            }),
                            linux: Some(p::LinuxPodSandboxStatus { namespaces: Some(p::Namespace {
                                options: s.expected_namespace_options.clone(),
                            }) }),
                            annotations: sb.annotations.clone(),
                        }) })
                    })
                }
                "/runtime.v1.RuntimeService/CreateContainer" => {
                    rpc!(p::CreateContainerRequest => p::ContainerId, |s, input| {
                        assert!(s.container.is_none());
                        assert_eq!(input.pod_sandbox_id, "sandbox-id");
                        let sandbox = input.sandbox_config.unwrap();
                        assert_eq!(sandbox.metadata.as_ref(), s.sandbox.as_ref().unwrap().metadata.as_ref());
                        assert_eq!(sandbox.annotations, s.sandbox.as_ref().unwrap().annotations);
                        assert_eq!(sandbox.log_directory, "/var/log/pods/demo_web_pod-uid");
                        let config = input.config.unwrap();
                        let image = config.image.as_ref().unwrap();
                        assert_eq!(image.user_specified_image, "quay.io/fedora/fedora:latest");
                        assert_eq!(config.labels[NAME], "demo_web_app");
                        assert_eq!(config.metadata.unwrap().name, "app");
                        assert_eq!(config.command, ["/bin/app"]);
                        assert_eq!(config.args, ["serve"]);
                        assert_eq!(config.working_dir, "/app");
                        assert_eq!(config.envs, [p::KeyValue { key: "VAR".into(), value: "10.88.0.2=value".into() }]);
                        assert_eq!(config.mounts, [p::Mount {
                                host_path: "/host/data".into(),
                                container_path: "/data".into(),
                                readonly: true,
                                selinux_relabel: true,
                            ..Default::default()
                        }, p::Mount {
                            container_path: "/artifact".into(),
                            readonly: true,
                            image: Some(p::ImageSpec {
                                image: "sha256:artifact".into(),
                                ..Default::default()
                            }),
                            ..Default::default()
                        }]);
                        assert_eq!(config.log_path, "app-2.log");
                        let linux = config.linux.unwrap();
                        assert_eq!(linux.resources.unwrap().memory_limit_in_bytes, 1024);
                        let security = linux.security_context.unwrap();
                        assert_eq!(security.namespace_options, s.expected_namespace_options);
                    if image.image == "sha256:fedora" {
                        assert!(security.run_as_user.is_none());
                    } else {
                        assert_eq!(image.image, "quay.io/fedora/fedora:latest");
                        assert_eq!(security.run_as_user.unwrap().value, 1234);
                    }
                        assert_eq!(security.run_as_group.unwrap().value, 2000);
                        assert_eq!(security.supplemental_groups, [4000]);
                        assert_eq!(security.capabilities.unwrap().drop_capabilities, ["ALL"]);
                        assert!(security.readonly_rootfs);
                        assert!(security.no_new_privs);
                        s.container = Some(p::Container {
                            id: "container-id".into(),
                            pod_sandbox_id: input.pod_sandbox_id,
                            image: config.image,
                            state: 0,
                            created_at: NOW,
                            labels: config.labels,
                        });
                        Ok(p::ContainerId { container_id: "container-id".into() })
                    })
                }
                "/runtime.v1.RuntimeService/ListContainers" => {
                    rpc!(p::ListContainersRequest => p::ListContainersResponse, |s, input| {
                        let foreign = p::Container { id: "foreign-id".into(), state: 1, ..Default::default() };
                        Ok(p::ListContainersResponse { containers: s.container.iter().chain([&foreign]).filter(|c| {
                            input.filter.as_ref().is_none_or(|f| {
                                (f.id.is_empty() || f.id == c.id)
                                    && f.label_selector.iter().all(|(k, v)| c.labels.get(k) == Some(v))
                            })
                        }).cloned().collect() })
                    })
                }
                "/runtime.v1.RuntimeService/StartContainer" => {
                    rpc!(p::ContainerId => p::Empty, |s, input| {
                        let c = s.container.as_mut().unwrap();
                        assert_eq!(input.container_id, c.id);
                        assert_eq!(c.state, 0);
                        c.state = 1;
                        Ok(p::Empty {})
                    })
                }
                "/runtime.v1.RuntimeService/ContainerStatus" => {
                    rpc!(p::ContainerId => p::ContainerStatusResponse, |s, input| {
                        let c = s.container.as_ref().filter(|c| c.id == input.container_id)
                            .ok_or_else(|| Status::not_found("container"))?;
                        Ok(p::ContainerStatusResponse { status: Some(p::ContainerStatus {
                            id: c.id.clone(),
                            state: c.state,
                            started_at: if c.state > 0 { NOW + 1 } else { 0 },
                            finished_at: if c.state == 2 { NOW + 2 } else { 0 },
                            exit_code: if c.state == 2 { 137 } else { 0 },
                            image_id: "sha256:fedora".into(),
                            log_path: s.log_path.clone(),
                            ..Default::default()
                        }) })
                    })
                }
                "/runtime.v1.RuntimeService/ExecSync" => {
                    rpc!(p::ExecSyncRequest => p::ExecSyncResponse, |s, input| {
                        assert_eq!(input.container_id, s.container.as_ref().unwrap().id);
                        assert_eq!(input.cmd, ["printf", "value with spaces"]);
                        assert_eq!(input.timeout, 3);
                        Ok(p::ExecSyncResponse { stdout: b"out".to_vec(), stderr: b"err".to_vec(), exit_code: 7 })
                    })
                }
                "/runtime.v1.RuntimeService/ContainerStats" => {
                    rpc!(p::ContainerId => p::ContainerStatsResponse, |s, input| {
                        assert_eq!(input.container_id, s.container.as_ref().unwrap().id);
                        Ok(p::ContainerStatsResponse { stats: Some(p::ContainerStats {
                            cpu: Some(p::CpuUsage {
                                usage_core_nano_seconds: Some(p::UInt64Value { value: 900 }),
                                usage_nano_cores: Some(p::UInt64Value { value: 400 }),
                            }),
                            memory: Some(p::MemoryUsage {
                                working_set_bytes: Some(p::UInt64Value { value: 100 }),
                                usage_bytes: Some(p::UInt64Value { value: 200 }),
                            }),
                        }) })
                    })
                }
                "/runtime.v1.RuntimeService/UpdateContainerResources" => {
                    rpc!(p::UpdateContainerResourcesRequest => p::Empty, |s, input| {
                        assert_eq!(input.container_id, s.container.as_ref().unwrap().id);
                        assert_eq!(input.linux.unwrap().memory_limit_in_bytes, 2048);
                        Ok(p::Empty {})
                    })
                }
                "/runtime.v1.RuntimeService/StopContainer" => {
                    rpc!(p::StopContainerRequest => p::Empty, |s, input| {
                        let c = s.container.as_mut().unwrap();
                        assert_eq!(input.container_id, c.id);
                        assert_eq!(input.timeout, 2);
                        c.state = 2;
                        Ok(p::Empty {})
                    })
                }
                "/runtime.v1.RuntimeService/RemoveContainer" => {
                    rpc!(p::ContainerId => p::Empty, |s, input| {
                        let c = s.container.take().unwrap();
                        assert_eq!(input.container_id, c.id);
                        assert_eq!(c.state, 2);
                        Ok(p::Empty {})
                    })
                }
                "/runtime.v1.RuntimeService/StopPodSandbox" => {
                    rpc!(p::SandboxId => p::Empty, |s, input| {
                        let sb = s.sandbox.as_mut().unwrap();
                        assert_eq!(input.pod_sandbox_id, sb.id);
                        sb.state = 1;
                        Ok(p::Empty {})
                    })
                }
                "/runtime.v1.RuntimeService/RemovePodSandbox" => {
                    rpc!(p::SandboxId => p::Empty, |s, input| {
                        let sb = s.sandbox.take().unwrap();
                        assert_eq!(input.pod_sandbox_id, sb.id);
                        assert_eq!(sb.state, 1);
                        assert!(s.container.is_none());
                        Ok(p::Empty {})
                    })
                }
                _ => Status::unimplemented("unexpected CRI method").into_http(),
            };

            Ok(response)
        })
    }
}

#[tokio::test]
async fn cri_lifecycle_over_unix_socket() {
    let tmp = tempfile::Builder::new()
        .prefix("c2-cri-")
        .tempdir()
        .unwrap();
    let endpoint = tmp.path().join("mock-crio.sock");
    let listener = UnixListener::bind(&endpoint).unwrap();
    let log_file = tmp.path().join("container.log");
    tokio::fs::write(&log_file, b"2026-11-30T11:00:00Z stdout P par\n2026-11-30T11:00:00Z stdout F tial\n2026-11-30T11:00:01Z stderr F failed\n").await.unwrap();
    let state = Arc::new(Mutex::new(MockState {
        log_path: log_file.to_str().unwrap().into(),
        ..Default::default()
    }));
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(Mock::<false>(state.clone()))
            .add_service(Mock::<true>(state))
            .serve_with_incoming(UnixListenerStream::new(listener)),
    );

    let backend = CriBackend::connect(&format!("unix://{}", endpoint.display()))
        .await
        .unwrap();
    assert_eq!(backend.version_identity().await.unwrap(), "cri-o://1.34.0");

    let image = "quay.io/fedora/fedora:latest";
    assert!(backend.inspect_image(image).await.is_err());
    assert!(backend.pull_image(image).next().await.unwrap().is_ok());
    let inspected_image = backend.inspect_image(image).await.unwrap();
    assert_eq!(inspected_image.id.as_deref(), Some("sha256:fedora"));
    assert_eq!(
        inspected_image.config.unwrap().user.as_deref(),
        Some("1234")
    );

    let sandbox_id = backend
        .create_container(
            "demo_web_pause",
            ContainerConfig {
                sandbox: Some(SandboxConfig {
                    pod_name: "web".into(),
                    namespace: "demo".into(),
                    uid: "pod-uid".into(),
                    annotations: std::collections::HashMap::from([(
                        "k8s.v1.cni.cncf.io/networks".into(),
                        "default/bridge-conf".into(),
                    )]),
                    share_process_namespace: true,
                    ..Default::default()
                }),
                hostname: Some("my-web".into()),
                supplemental_groups: vec![4000],
                selinux: Some(SelinuxConfig {
                    level: "s0".into(),
                    ..Default::default()
                }),
                seccomp: Some(SeccompConfig::RuntimeDefault),
                host_config: Some(HostConfig {
                    dns: Some(vec!["10.96.0.10".into()]),
                    sysctls: Some([("net.ipv4.ip_forward".into(), "1".into())].into()),
                    port_bindings: Some(
                        [(
                            "80/udp".into(),
                            Some(vec![PortBinding {
                                host_port: Some("8080".into()),
                                host_ip: Some("127.0.0.1".into()),
                            }]),
                        )]
                        .into(),
                    ),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    backend.start_container("demo_web_pause").await.unwrap();
    let pause = backend.inspect_container(&sandbox_id).await.unwrap();
    let network = pause.network_settings.unwrap();
    assert_eq!(network.ip_address.as_deref(), Some("10.88.0.2"));
    assert_eq!(
        network.networks.unwrap()["cni"].ip_address.as_deref(),
        Some("10.88.0.2")
    );
    let pause_state = pause.state.unwrap();
    assert_eq!(pause_state.status, Some(ContainerStateStatus::Running));
    assert_eq!(
        pause_state.started_at.as_deref(),
        Some("2023-11-14T22:13:20+00:00")
    );

    // Reconnect before creation as well as before cleanup to prove that both
    // operations recover the sandbox and its metadata from the runtime.
    drop(backend);
    let backend = CriBackend::connect(endpoint.to_str().unwrap())
        .await
        .unwrap();
    let cfg = ContainerConfig {
        attempt: 2,
        image: Some(image.into()),
        entrypoint: Some(vec!["/bin/app".into()]),
        cmd: Some(vec!["serve".into()]),
        working_dir: Some("/app".into()),
        user: Some("1234:2000".into()),
        env: Some(vec!["VAR=10.88.0.2=value".into()]),
        run_as_non_root: true,
        supplemental_groups: vec![4000],
        host_config: Some(HostConfig {
            network_mode: Some(format!("container:{sandbox_id}")),
            binds: Some(vec!["/host/data:/data:ro,z".into()]),
            mounts: Some(vec![Mount {
                image: Some("sha256:artifact".into()),
                target: Some("/artifact".into()),
                ..Default::default()
            }]),
            readonly_rootfs: Some(true),
            cap_drop: Some(vec!["ALL".into()]),
            security_opt: Some(vec!["no-new-privileges".into()]),
            memory: Some(1024),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut root = cfg.clone();
    root.user = Some("0".into());
    assert!(backend
        .create_container("demo_web_app", root)
        .await
        .unwrap_err()
        .to_string()
        .contains("runAsNonRoot"));
    let container_id = backend
        .create_container("demo_web_app", cfg.clone())
        .await
        .unwrap();
    assert_eq!(
        backend
            .inspect_container("demo_web_app")
            .await
            .unwrap()
            .state
            .unwrap()
            .status,
        Some(ContainerStateStatus::Created)
    );
    backend.start_container("demo_web_app").await.unwrap();
    let app = backend.inspect_container(&container_id).await.unwrap();
    assert_eq!(
        app.state.unwrap().status,
        Some(ContainerStateStatus::Running)
    );
    assert_eq!(app.image.as_deref(), Some("sha256:fedora"));
    assert!(backend.inspect_container("foreign-id").await.is_err());
    assert_eq!(
        backend
            .pod_container_id("demo", "web", "pod-uid", "app")
            .await
            .unwrap(),
        container_id
    );
    assert!(backend
        .pod_container_id("other", "web", "pod-uid", "app")
        .await
        .is_err());
    assert!(backend
        .pod_container_id("demo", "web", "old-uid", "app")
        .await
        .is_err());
    backend
        .update_container(
            "demo_web_app",
            UpdateContainerOptions {
                memory: Some(2048),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let stats = backend
        .stats("demo_web_app", StatsOptions::default())
        .next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stats.memory_usage, Some(100));
    assert_eq!(stats.cpu_nano_cores, Some(400));
    assert_eq!(stats.cpu_total_usage, 900);

    let exec_id = backend
        .create_exec(
            "demo_web_app",
            CreateExecOptions {
                cmd: Some(vec!["printf".into(), "value with spaces".into()]),
                attach_stdout: Some(true),
                attach_stderr: Some(true),
                timeout_secs: Some(3),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let StartExecResults::Attached { output, .. } = backend.start_exec(&exec_id).await.unwrap()
    else {
        panic!("expected exec output");
    };
    let out = output.map(|item| item.unwrap()).collect::<Vec<_>>().await;
    assert_eq!(
        out,
        [
            LogOutput::StdOut {
                message: b"out".to_vec()
            },
            LogOutput::StdErr {
                message: b"err".to_vec()
            },
        ]
    );
    assert_eq!(
        backend.inspect_exec(&exec_id).await.unwrap().exit_code,
        Some(7)
    );

    let logs = backend
        .logs(
            "demo_web_app",
            LogsOptions {
                stdout: true,
                stderr: true,
                tail: "all".into(),
                follow: false,
            },
        )
        .map(|item| item.unwrap())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(
        logs,
        [
            LogOutput::StdOut {
                message: b"partial\n".to_vec()
            },
            LogOutput::StdErr {
                message: b"failed\n".to_vec()
            },
        ]
    );
    let tail = backend
        .logs(
            "demo_web_app",
            LogsOptions {
                stdout: false,
                stderr: true,
                tail: "1".into(),
                follow: false,
            },
        )
        .next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        tail,
        LogOutput::StdErr {
            message: b"failed\n".to_vec()
        }
    );

    drop(backend);
    let backend = Arc::new(
        CriBackend::connect(endpoint.to_str().unwrap())
            .await
            .unwrap(),
    );
    let runtime = crate::runtime::ContainerRuntime::with_backend(
        backend.clone(),
        tmp.path().join("volumes").to_str().unwrap().into(),
        "10.96.0.10".into(),
        "cluster.local".into(),
        "cni".into(),
        "127.0.0.1".into(),
        false,
    )
    .await
    .unwrap();
    assert_eq!(runtime.cri_identity(), Some("cri-o://1.34.0"));
    assert_eq!(
        runtime.get_pod_ip("demo", "web").await.unwrap().as_deref(),
        Some("10.88.0.2")
    );
    assert!(runtime.is_pod_running("demo", "web").await.unwrap());
    assert!(!runtime.is_pod_running("default", "web").await.unwrap());
    let list = backend
        .list_containers(ListContainersOptions {
            filters: [("name".into(), vec!["^/demo_web_".into()])].into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].names.as_ref().unwrap(), &["/demo_web_pause"]);
    assert_eq!(list[1].names.as_ref().unwrap(), &["/demo_web_app"]);
    assert_eq!(
        list[1]
            .host_config
            .as_ref()
            .unwrap()
            .network_mode
            .as_deref(),
        Some("container:demo_web_pause")
    );

    backend
        .stop_container(&container_id, StopContainerOptions { t: 2 })
        .await
        .unwrap();
    let state = backend
        .inspect_container("demo_web_app")
        .await
        .unwrap()
        .state
        .unwrap();
    assert_eq!(state.status, Some(ContainerStateStatus::Exited));
    assert_eq!(state.exit_code, Some(137));
    assert!(state.finished_at.is_some());
    let removed = runtime
        .garbage_collect_containers(&["demo/web".to_owned()].into())
        .await
        .unwrap();
    assert_eq!(removed, 0);
    let completed: Vec<_> = backend
        .timestamped_logs(
            "demo_web_app",
            LogsOptions {
                stdout: true,
                stderr: false,
                tail: "1".into(),
                follow: false,
            },
        )
        .collect()
        .await;
    assert_eq!(
        completed.into_iter().next().unwrap().unwrap(),
        LogOutput::StdOut {
            message: b"2026-11-30T11:00:00Z partial\n".to_vec(),
        }
    );
    backend
        .remove_container("demo_web_app", RemoveContainerOptions::default())
        .await
        .unwrap();
    let mut from_image_user = cfg;
    from_image_user.user = None;
    from_image_user.run_as_group = Some(2000);
    backend
        .create_container("demo_web_app", from_image_user)
        .await
        .unwrap();
    backend.start_container("demo_web_app").await.unwrap();
    backend
        .stop_container("demo_web_app", StopContainerOptions { t: 2 })
        .await
        .unwrap();
    backend
        .remove_container("demo_web_app", RemoveContainerOptions::default())
        .await
        .unwrap();
    backend
        .stop_container("demo_web_pause", StopContainerOptions::default())
        .await
        .unwrap();
    backend
        .remove_container(&sandbox_id, RemoveContainerOptions::default())
        .await
        .unwrap();
    assert!(backend
        .list_containers(ListContainersOptions {
            all: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .is_empty());

    server.abort();
}
