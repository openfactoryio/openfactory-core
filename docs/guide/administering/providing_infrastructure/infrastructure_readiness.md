# 2.9. Infrastructure readiness

The Administrator and Manager establish that the infrastructure provided is suitable for the intended factory deployment. The following checklist summarizes the outcome of the preceding sections.

## Readiness checklist

| Infrastructure | Expected condition before handover |
| --- | --- |
| Docker / Docker Swarm | Execution environment operational, management access available and sufficient eligible resources for the intended workloads. |
| Kafka | Cluster operational; relevant clients can reach the broker endpoints and the agreed topic configuration is supported. |
| ksqlDB | Service operational, connected to the intended Kafka cluster and available for deployment of the processing topology. |
| NATS | Messaging service operational; the intended forwarders and consumers can access the relevant cluster endpoints. |
| Traefik, when required | Routing infrastructure, workload discovery, client DNS and backend connectivity prepared. |
| Prometheus, when required | Metrics collection infrastructure prepared; discovery and scrape connectivity arrangements agreed. |
| Networking | Underlying connectivity and constraints established for the working environment, execution nodes, supporting services and equipment. |
| Storage, when required | Storage services, access arrangements, persistence and placement requirements established. |
| Working environment and permissions | Designated account and host available, required tools and authorized operations accessible. |

Some checks depend on components or virtual networks that the Manager has not yet deployed. Agree on the procedure to complete those checks during deployment, rather than treating the not-yet-deployed factory as operational.

## Information to hand over

The Manager needs the infrastructure connection information and deployment constraints to configure the factory.

| Information | Use in OpenFactory |
| --- | --- |
| Deployment platform and management host | `DEPLOYMENT_PLATFORM` and access to the working environment. |
| Kafka bootstrap broker addresses | `KAFKA_BROKER`. |
| ksqlDB API URL | `KSQLDB_URL`. |
| NATS client URLs and cluster grouping | `NATS_CLUSTER_*` settings of the Asset Router and Asset Forwarders. |
| Application base domain, when application routing is required | `OPENFACTORY_BASE_DOMAIN` and application routing definitions. |
| Monitoring arrangements, when required | Factory-specific metrics discovery and scrape configuration. |
| Network and storage constraints | Virtual network creation and device and application definitions. |
| Resource, placement and access constraints | Deployment definitions and the agreed deployment procedures. |

The information can be maintained as part of the factory's infrastructure documentation. Credentials and other sensitive access information must be conveyed through the agreed secure mechanisms, rather than recorded in the shared factory repository.

The `ASSET_ROUTER_URL` is determined by the Manager when deploying the OpenFactory Asset Router on the provided infrastructure. The Administrator provides the connectivity needed for the resulting endpoint; the router itself is not an infrastructure service that must already be running at handover.

The Manager uses this handover information following {doc}`/guide/managing/framework/deployment_environment` and {doc}`/guide/managing/factories_as_code/configuring_openfactory`.

```{admonition} Infrastructure readiness and factory readiness
:class: note

{fas}`server` An operational infrastructure is the starting point for deployment of the factory. Its readiness does not imply that the OpenFactory streaming topology, runtime, connectors or applications are already deployed. Verification of the complete OpenFactory system takes place as the Manager deploys these components.
```
