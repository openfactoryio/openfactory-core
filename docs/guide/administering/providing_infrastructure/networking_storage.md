# 2.6. Networking and storage

The Administrator provides the underlying network and storage infrastructure. The Manager uses these services when defining the virtual factory networks and the storage requirements of deployed applications.

## Network connectivity

The virtual Docker network used by OpenFactory is named `factory-net` by default. The Manager creates the network as an overlay network in Docker Swarm or a bridge network in standalone Docker, following {doc}`/guide/managing/factories_as_code/factory_network`.

The Administrator ensures that the infrastructure supports the creation and operation of these networks and provides any necessary addressing, routing, DNS and firewall constraints. Existing network address spaces and routes must be taken into account to avoid conflicts.

Supporting infrastructure does not have to be connected to `factory-net`. A Kafka cluster running on separate servers, for example, can serve OpenFactory as long as the relevant clients can reach its broker addresses. If a supporting service needs to use a Docker network directly, coordinate its attachment with the Manager.

The following communication paths need to be considered according to the capabilities deployed:

| From | To | Purpose |
| --- | --- | --- |
| Manager's working environment | Docker management interface, Kafka, ksqlDB and Asset Router | Deployment, streaming configuration and asset access. |
| OpenFactory services | Kafka and ksqlDB | Event publication, consumption and access to derived state. |
| ksqlDB | Kafka | Stream processing. |
| Asset Forwarders and asset event consumers | NATS | Publication and subscription of live asset events. |
| Asset event consumers | Asset Router | Lookup of NATS connection information. |
| Connectors | Industrial equipment, or equipment to connectors as required | Device integration. |
| Execution nodes | Container image registries and storage services | Image retrieval and application persistence. |
| Application clients | Traefik routing entry points | Access to exposed applications, when required. |
| Traefik | Application HTTP endpoints | Forwarding client requests, when required. |
| Prometheus | Discovery source and application metrics endpoints | Metrics discovery and collection, when required. |

These are logical communication paths, not a list of ports to open indiscriminately. Their actual endpoints and access arrangements depend on the factory's infrastructure and selected protocols. Include the working environment's package and source repository access when preparing connectivity.

A successful test from a host does not establish connectivity from containers running on that host or tasks running on other nodes. Tests should reflect the network environment of the actual client or workload.

## Storage

The storage requirements of infrastructure services such as Kafka and Prometheus are part of their respective infrastructure deployments. Separately, applications deployed through OpenFactory may require persistent files or access to shared data.

The Administrator determines the available storage services, taking into account capacity, access permissions, recovery and availability requirements. The Manager specifies the application storage requirements in the application definition, using the supported backends described in {doc}`/guide/applications/definition`.

In a distributed deployment, a path or local volume on one node does not imply that its contents are available on other nodes. Where an application requires access to the same data following rescheduling or from multiple replicas, the storage arrangement and placement restrictions must support this requirement.

## Readiness and handover

Provide the Manager with:

- Virtual network addressing and connectivity requirements, including access to industrial equipment.
- Available DNS names, routes and any network restrictions relevant to deployment.
- Available storage backends, paths or service endpoints and the applicable access permissions.
- Storage capacity, persistence and placement constraints relevant to applications.

Verify the required network paths and the intended storage access from the environments in which the workloads will run, coordinating tests that require deployment with the Manager.

## Official documentation

- [Docker networking](https://docs.docker.com/engine/network/)
- [Docker storage volumes](https://docs.docker.com/engine/storage/volumes/)
