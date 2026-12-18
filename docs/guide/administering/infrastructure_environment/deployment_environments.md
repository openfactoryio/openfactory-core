# 1.3. Deployment environments

OpenFactory supports standalone Docker and Docker Swarm deployments. The choice of deployment environment is an infrastructure decision that should be made in coordination with the Manager, taking into account the needs of the factory.

The same asset model, Unified Namespace and declarative device and application definitions are used in both environments. The deployment mechanisms and infrastructure requirements differ.

## Docker Swarm

Docker Swarm is the reference deployment environment used throughout the OpenFactory User Guide.

A Swarm cluster allows the execution of OpenFactory services to be distributed across multiple nodes. Swarm manager nodes manage the cluster and worker nodes execute service tasks; manager nodes may also execute tasks if configured to do so.

The Administrator provides a functioning Swarm cluster and identifies the designated manager node from which OpenFactory deployment operations are performed. The Manager does not need to administer the cluster membership or connect individually to each node in order to deploy services.

```{mermaid}
flowchart TB
    Workstation["Manager's workstation"]
    subgraph Swarm["Docker Swarm cluster"]
        ManagerNode["Designated manager node<br/>Working environment"]
        A["Node A"]
        B["Node B"]
        ManagerNode -->|Service deployment| A
        ManagerNode --> B
    end
    Workstation -->|Authorized remote access| ManagerNode
```

This is an example of a distributed deployment. A Swarm can also consist of a single node. Using Swarm, by itself, does not establish high availability: the capacity, placement, persistence and redundancy of the infrastructure must meet the needs of the factory.

For cluster management, node configuration and service orchestration, consult the official [Docker Swarm documentation](https://docs.docker.com/engine/swarm/).

## Standalone Docker

In a standalone Docker deployment, OpenFactory deploys containers on a Docker host rather than deploying services to a Swarm cluster.

The Administrator provides an operational Docker engine, appropriate access to the host and connectivity to the infrastructure services and equipment required by the factory. The Manager's working environment is maintained on the Docker host in the reference organization used by this guide.

Standalone Docker may be appropriate for experiments, laboratories or installations whose requirements can be met on a single execution host. It does not provide Swarm's cluster-wide service scheduling. Infrastructure services such as Kafka and NATS can still be provided independently of that host.

For Docker Engine installation and administration, consult the official [Docker Engine documentation](https://docs.docker.com/engine/).

## Choosing the deployment environment

| Consideration | Standalone Docker | Docker Swarm |
| --- | --- | --- |
| Execution scope | Individual Docker host. | One or more nodes in a Swarm cluster. |
| OpenFactory deployment mechanism | Containers. | Swarm services and tasks. |
| Manager's working environment | On the designated Docker host. | On the designated Swarm manager node. |
| Virtual networking | Docker bridge networks in the reference configuration. | Docker overlay networks in the reference configuration. |

The details of virtual network creation and the selection of the deployment platform in OpenFactory are covered in {doc}`/guide/managing/factories_as_code/factory_network` and {doc}`/guide/managing/factories_as_code/configuring_openfactory`.

The availability of the execution environment should be considered separately from the availability of the data infrastructure. Distributing OpenFactory services across several nodes does not automatically make Kafka, ksqlDB, NATS or application storage redundant.

## The OpenFactory SDK

The [OpenFactory SDK](https://github.com/openfactoryio/openfactory-sdk) provides a self-contained development environment with local infrastructure. It is intended for developing and testing OpenFactory software and for exploring the framework without a dedicated deployment environment.

In {doc}`/discover/hello_world`, the SDK prepared the local Docker environment and started the supporting infrastructure and OpenFactory runtime through the `spinup` command.

The SDK is a development environment, not a prescribed production infrastructure configuration. Its infrastructure configuration can provide a concrete reference for a local environment matching an OpenFactory release, but its sizing and operational arrangements should not be interpreted as production recommendations.

The following section describes the common infrastructure requirements to consider, regardless of the deployment environment selected.
