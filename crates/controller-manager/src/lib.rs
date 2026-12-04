// Library interface for controller-manager
pub mod controllers;
pub use controllers::*;

use controllers::{
    apiservice::APIServiceAvailabilityController,
    certificate_signing_request::CertificateSigningRequestController, crd::CRDController,
    cronjob::CronJobController, daemonset::DaemonSetController, deployment::DeploymentController,
    dynamic_provisioner::DynamicProvisionerController, endpoints::EndpointsController,
    endpointslice::EndpointSliceController, events::EventsController,
    garbage_collector::GarbageCollector, hpa::HorizontalPodAutoscalerController,
    ingress::IngressController, job::JobController, loadbalancer::LoadBalancerController,
    namespace::NamespaceController, network_policy::NetworkPolicyController, node::NodeController,
    pod_disruption_budget::PodDisruptionBudgetController, pv_binder::PVBinderController,
    replicaset::ReplicaSetController, replicationcontroller::ReplicationControllerController,
    resource_quota::ResourceQuotaController, service::ServiceController,
    serviceaccount::ServiceAccountController, statefulset::StatefulSetController,
    storage_version_migration::StorageVersionMigrationController, ttl_controller::TTLController,
    volume_expansion::VolumeExpansionController, volume_snapshot::VolumeSnapshotController,
    vpa::VerticalPodAutoscalerController,
};
use rusternetes_storage::StorageBackend;
use std::sync::Arc;
use tracing::{error, info};

/// Configuration for the controller-manager component.
#[derive(Clone)]
pub struct ControllerManagerConfig {
    pub sync_interval: u64,
    pub admission_plugins: rusternetes_common::admission::PodAdmissionPlugins<StorageBackend>,
    pub extra_local_provisioners: Vec<String>,
    pub extra_namespaced_resources: Vec<String>,
}

/// Run the controller-manager component.
///
/// Spawns all controllers as tokio tasks and waits for ctrl-c.
pub async fn run(
    storage: Arc<StorageBackend>,
    config: ControllerManagerConfig,
) -> anyhow::Result<()> {
    info!("Starting Rusternetes Controller Manager");

    let interval = config.sync_interval;

    // No leader election in all-in-one mode — single instance
    let cloud_provider: Option<Arc<dyn rusternetes_common::cloud_provider::CloudProvider>> = None;

    // Spawn all controllers
    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(LoadBalancerController::new(
            s,
            cloud_provider,
            "rusternetes".to_string(),
            interval,
        ));
        if let Err(e) = c.run().await {
            error!("LoadBalancer controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(DeploymentController::new(s, interval));
        if let Err(e) = c.run().await {
            error!("Deployment controller error: {}", e);
        }
    });

    let s = storage.clone();
    let plugins = config.admission_plugins.clone();
    tokio::spawn(async move {
        let c = Arc::new(
            ReplicationControllerController::new(s, interval).with_admission_plugins(plugins),
        );
        if let Err(e) = c.run().await {
            error!("ReplicationController controller error: {}", e);
        }
    });

    let s = storage.clone();
    let plugins = config.admission_plugins.clone();
    tokio::spawn(async move {
        let c = Arc::new(ReplicaSetController::new(s, interval).with_admission_plugins(plugins));
        if let Err(e) = c.run().await {
            error!("ReplicaSet controller error: {}", e);
        }
    });

    let s = storage.clone();
    let plugins = config.admission_plugins.clone();
    tokio::spawn(async move {
        let c = Arc::new(StatefulSetController::new(s).with_admission_plugins(plugins));
        if let Err(e) = c.run().await {
            error!("StatefulSet controller error: {}", e);
        }
    });

    let s = storage.clone();
    let plugins = config.admission_plugins.clone();
    tokio::spawn(async move {
        let c = Arc::new(DaemonSetController::new(s).with_admission_plugins(plugins));
        if let Err(e) = c.run().await {
            error!("DaemonSet controller error: {}", e);
        }
    });

    let s = storage.clone();
    let plugins = config.admission_plugins;
    tokio::spawn(async move {
        let c = Arc::new(JobController::new(s).with_admission_plugins(plugins));
        if let Err(e) = c.run().await {
            error!("Job controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(CronJobController::new(s));
        if let Err(e) = c.run().await {
            error!("CronJob controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(PVBinderController::new(s));
        if let Err(e) = c.run().await {
            error!("PV/PVC Binder controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(
            DynamicProvisionerController::new(s)
                .with_extra_local_provisioners(config.extra_local_provisioners),
        );
        if let Err(e) = c.run().await {
            error!("Dynamic Provisioner controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(VolumeSnapshotController::new(s));
        if let Err(e) = c.run().await {
            error!("Volume Snapshot controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(VolumeExpansionController::new(s));
        if let Err(e) = c.run().await {
            error!("Volume Expansion controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(EndpointsController::new(s));
        if let Err(e) = c.run().await {
            error!("Endpoints controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(EndpointSliceController::new(s));
        if let Err(e) = c.run().await {
            error!("EndpointSlice controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(EventsController::new(s, interval));
        c.run().await;
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(ResourceQuotaController::new(s));
        if let Err(e) = c.run().await {
            error!("ResourceQuota controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = GarbageCollector::new(s);
        c.run().await;
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(HorizontalPodAutoscalerController::new(s));
        if let Err(e) = c.run().await {
            error!("HPA controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(VerticalPodAutoscalerController::new(s));
        c.run().await;
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(TTLController::new(s));
        c.run().await;
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(PodDisruptionBudgetController::new(s));
        if let Err(e) = c.run().await {
            error!("PodDisruptionBudget controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(NetworkPolicyController::new(s));
        if let Err(e) = c.run().await {
            error!("NetworkPolicy controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(IngressController::new(s));
        if let Err(e) = c.run().await {
            error!("Ingress controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(CertificateSigningRequestController::new(s));
        if let Err(e) = c.run().await {
            error!("CertificateSigningRequest controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(CRDController::new(s));
        if let Err(e) = c.run().await {
            error!("CRD controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(
            NamespaceController::new(s)
                .with_extra_namespaced_resources(config.extra_namespaced_resources),
        );
        if let Err(e) = c.run().await {
            error!("Namespace controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(controllers::taint_eviction::TaintEvictionController::new(s));
        if let Err(e) = c.run().await {
            error!("TaintEviction controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(ServiceAccountController::new(s));
        if let Err(e) = c.run().await {
            error!("ServiceAccount controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(ServiceController::new(s));
        if let Err(e) = c.run().await {
            error!("Service controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(NodeController::new(s));
        if let Err(e) = c.run().await {
            error!("Node controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(APIServiceAvailabilityController::new(s));
        if let Err(e) = c.run().await {
            error!("APIService availability controller error: {}", e);
        }
    });

    let s = storage.clone();
    tokio::spawn(async move {
        let c = Arc::new(StorageVersionMigrationController::new(s));
        if let Err(e) = c.run().await {
            error!("StorageVersionMigration controller error: {}", e);
        }
    });

    info!("All controllers started successfully");

    // Keep alive until shutdown
    tokio::signal::ctrl_c().await?;
    info!("Shutting down controller manager");

    Ok(())
}
