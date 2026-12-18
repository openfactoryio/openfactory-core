# 2.1. Docker and Docker Swarm

Docker provides the execution environment for OpenFactory services, connectors and applications. Docker Swarm is the reference deployment environment used in this guide; standalone Docker is also supported.

## Providing the execution environment

In a Docker Swarm deployment, the Administrator provides an operational cluster with the resources and node roles required by the factory. A designated manager node provides the interface through which the Manager deploys and manages services. The Manager may deploy services across the cluster without administering its individual nodes.

In a standalone Docker deployment, the Administrator provides an operational Docker host. OpenFactory deploys containers on this host rather than services distributed across a cluster.

In both cases, the execution infrastructure must support:

- Creation of the virtual Docker networks required by OpenFactory.
- Access to the container image registries used by the factory.
- Connectivity from the deployed workloads to supporting services and equipment.
- The storage and resource requirements of the intended applications.

In Swarm, these requirements apply to all nodes eligible to run the corresponding workloads, not just the designated manager node. The Administrator and Manager agree on any node labels, placement constraints and resource limits needed to respect the infrastructure design.

Docker Compose may be used to manage supporting services when appropriate. The choice of Docker Swarm or standalone Docker for OpenFactory does not require the Administrator to use that same deployment mechanism for the supporting infrastructure services.

## Readiness and handover

Verify that the Docker engine is operational and, in Swarm, that the cluster has functioning management and sufficient eligible nodes to run the intended services. Verify image registry connectivity and the ability to create the required networks and run workloads under the agreed permissions.

Provide the Manager with:

- The selected deployment platform and designated host or Swarm manager node.
- The authorized way to access that host and its Docker management interface.
- Available execution resources, node labels and placement constraints.
- Registry access arrangements and relevant network or storage restrictions.

The Manager uses the deployment platform when configuring OpenFactory through `DEPLOYMENT_PLATFORM`. The virtual factory network is prepared as described in {doc}`/guide/managing/factories_as_code/factory_network`.

## Official documentation

- [Docker Engine](https://docs.docker.com/engine/)
- [Docker Swarm](https://docs.docker.com/engine/swarm/)
- [Docker Compose](https://docs.docker.com/compose/)
