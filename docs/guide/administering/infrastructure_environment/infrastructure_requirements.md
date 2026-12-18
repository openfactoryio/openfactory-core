# 1.4. Infrastructure requirements

The infrastructure requirements of a factory depend on the intended OpenFactory release, the capabilities to be deployed and the operational needs of the factory.

The Administrator should consider these requirements together with the Manager before selecting or preparing the infrastructure.

## Infrastructure services

The following table identifies the principal infrastructure services used by OpenFactory. It refers to the core runtime established in {doc}`/guide/managing/factories_as_code/deploying_runtime` and to the additional capabilities that may be required.

| Infrastructure | Purpose in OpenFactory | Required for | Official documentation |
| --- | --- | --- | --- |
| Docker / Docker Swarm | Execution of OpenFactory containers or services. | Core deployment | [Docker](https://docs.docker.com/engine/) |
| Kafka | Persistent asset events and runtime information. | Streaming foundation | [Apache Kafka](https://kafka.apache.org/documentation/) |
| ksqlDB | Execution of the OpenFactory stream processing topology. | Streaming foundation | [ksqlDB](https://docs.confluent.io/platform/current/ksqldb/overview.html) |
| NATS | Distribution of live asset events. | Asset fan-out layer | [NATS](https://docs.nats.io/) |
| Traefik | Routing of HTTP requests to exposed applications. | Application exposure, when required | [Traefik](https://doc.traefik.io/traefik/) |
| Prometheus | Collection of operational metrics. | Monitoring, when required | [Prometheus](https://prometheus.io/docs/) |

The OpenFactory components configured and deployed by the Manager, such as the Asset Router and Asset Forwarders, are not additional infrastructure products.

Monitoring and application exposure are not general prerequisites for the operation of the core runtime. The particular applications and the operational requirements of the factory determine whether these capabilities are needed. Release-specific deployment prerequisites should also be taken into account.

## Software versions and compatibility

OpenFactory platform components are versioned and released in coordination with one another, as explained in {doc}`/guide/managing/framework/openfactory_versions`.

The external infrastructure services have independent version lifecycles. Their versions need not match the OpenFactory release number. The Administrator and Manager must establish a compatible combination of infrastructure services and OpenFactory software for the intended deployment.

Consult the release information and any documented requirements for the selected OpenFactory release. The infrastructure versions used by the corresponding OpenFactory SDK can serve as a reference for a tested development environment, but do not constitute a complete production compatibility matrix.

Changes to infrastructure versions, authentication mechanisms or service interfaces should be evaluated in conjunction with the OpenFactory components that use them.

## Resources, persistence and availability

There is no single infrastructure sizing appropriate for every factory. Requirements depend, for example, on:

- The number of integrated assets and their event rates.
- The retention and redundancy requirements of the asset event streams.
- The number of applications and live event consumers.
- The processing, storage and network workload of the deployed services.
- The operational availability and recovery requirements of the factory.

The Manager provides the expected factory workload and requirements. The Administrator selects the infrastructure capacity, storage arrangements and redundancy appropriate to these requirements.

Kafka's persistent event streams are part of the basis for reconstructing derived asset state. Infrastructure storage, replication and data protection must therefore be considered together with the application's data recovery requirements. Other components may have independent persistence requirements, depending on their functionality.

```{admonition} Infrastructure capacity and factory composition
:class: note

{fas}`layer-group` Adding OpenFactory services and applications does not automatically increase the capacity of Kafka, ksqlDB, NATS or the execution infrastructure. The Administrator and Manager coordinate changes to infrastructure capacity and the composition of the factory.
```

## Connectivity and access

The Administrator establishes network connectivity and authorizes the access required by the Manager and the deployed services.

Consider the required communication paths from both the working environment and the actual container execution environment. These may include access to the data infrastructure, software and container image repositories, industrial equipment, application storage, and the interfaces through which users access applications.

The Manager must also be able to perform the required deployment operations, including the creation of virtual Docker networks and the establishment of the OpenFactory streaming topology, either directly or through the agreed operational procedures.

Access should be limited to the people and components that need it. In particular, Docker daemon access is a privileged capability and should not be granted to an application merely because it runs in a container. Refer to the official [Docker Engine security documentation](https://docs.docker.com/engine/security/) when establishing access policies.

Authentication and infrastructure access mechanisms must be agreed and verified for the selected OpenFactory release and applications. Credentials and other sensitive information should be provided through appropriate mechanisms rather than included in the shared factory description.

## Preparing the environment for handover

An environment meeting the requirements of the factory must be operational and usable by the Manager.

The Administrator provides the relevant endpoints, access permissions, network and storage constraints, and other configuration information required by the Manager. The interface from the Manager's perspective is described in {doc}`/guide/managing/framework/deployment_environment`.

The infrastructure preparation and readiness considerations will be developed for the individual services in the following chapter. The deployment of the OpenFactory runtime itself remains part of {doc}`/guide/managing`.
