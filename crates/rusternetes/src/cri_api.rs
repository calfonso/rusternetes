//! Local CRI access for authorized pod subresources in the embedded API server.

use anyhow::{ensure, Context, Result};
use futures::StreamExt;
use rusternetes_api_server::state::{ExecOutput, LocalPodRuntime};
use rusternetes_common::resources::Pod;
use rusternetes_kubelet::backend::{
    ContainerBackend, CreateExecOptions, CriBackend, LogOutput, LogsOptions, StartExecResults,
};
use std::sync::Arc;

pub(crate) struct LocalCri {
    pub backend: Arc<CriBackend>,
    pub node_name: String,
}

impl LocalCri {
    async fn id(&self, pod: &Pod, container: &str) -> Result<String> {
        let node = pod.spec.as_ref().and_then(|spec| spec.node_name.as_deref());
        ensure!(
            node == Some(self.node_name.as_str()),
            "Pod is not assigned to the local node"
        );

        self.backend
            .pod_container_id(
                pod.metadata.namespace.as_deref().unwrap_or("default"),
                &pod.metadata.name,
                &pod.metadata.uid,
                container,
            )
            .await
    }
}

#[async_trait::async_trait]
impl LocalPodRuntime for LocalCri {
    async fn exec(&self, pod: &Pod, container: &str, command: Vec<String>) -> Result<ExecOutput> {
        let id = self.id(pod, container).await?;
        let exec = self
            .backend
            .create_exec(
                &id,
                CreateExecOptions {
                    cmd: Some(command),
                    attach_stdout: Some(true),
                    attach_stderr: Some(true),
                    ..Default::default()
                },
            )
            .await?;
        let StartExecResults::Attached { mut output } = self.backend.start_exec(&exec).await?
        else {
            anyhow::bail!("CRI exec did not return output");
        };

        let mut result = ExecOutput::default();
        while let Some(chunk) = output.next().await {
            match chunk? {
                LogOutput::StdOut { message } => result.stdout.extend(message),
                LogOutput::StdErr { message } => result.stderr.extend(message),
                _ => {}
            }
        }
        result.exit_code = self
            .backend
            .inspect_exec(&exec)
            .await?
            .exit_code
            .context("CRI exec did not return an exit code")?;
        Ok(result)
    }

    async fn logs(
        &self,
        pod: &Pod,
        container: &str,
        tail_lines: Option<i32>,
        limit_bytes: Option<i64>,
    ) -> Result<Vec<u8>> {
        let id = self.id(pod, container).await?;
        let limit = limit_bytes
            .map(usize::try_from)
            .transpose()
            .context("Negative log byte limit")?;
        let mut logs = self.backend.logs(
            &id,
            LogsOptions {
                stdout: true,
                stderr: true,
                tail: tail_lines.map_or_else(|| "all".into(), |n| n.to_string()),
            },
        );
        let mut result = Vec::new();
        while let Some(record) = logs.next().await {
            let (LogOutput::StdOut { mut message } | LogOutput::StdErr { mut message }) = record?
            else {
                continue;
            };
            if let Some(limit) = limit {
                message.truncate(limit.saturating_sub(result.len()));
            }
            result.extend(message);
            if limit == Some(result.len()) {
                break;
            }
        }
        Ok(result)
    }
}
