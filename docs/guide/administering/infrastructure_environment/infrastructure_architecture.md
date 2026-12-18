# 1.2. The infrastructure architecture

From the Administrator's perspective, an OpenFactory deployment consists of an execution environment, infrastructure services and the connectivity that allows the OpenFactory components to use them.

The OpenFactory framework defines the industrial assets, event processing and applications of the factory. The Administrator provides the technical foundation on which these components operate.

```{mermaid}
flowchart TB
    Manager["Manager's working environment"]

    subgraph Execution["Execution environment"]
        direction TB
        Docker["Docker / Docker Swarm"]
        Workloads["OpenFactory workloads"]
        Docker -->|Hosts| Workloads
    end

    subgraph Services["Data infrastructure"]
        direction LR
        Kafka["Kafka"]
        KSQL["ksqlDB"]
        NATS["NATS"]
        KSQL <-->|Stream processing| Kafka
    end

    Equipment["Industrial equipment"]
    Users["Users and external systems"]
    Traefik["Traefik (when required)"]
    Prometheus["Prometheus (when required)"]

    Manager -->|Deployment and management| Docker
    Workloads <--> Kafka
    Workloads <--> KSQL
    Workloads <--> NATS
    Equipment <--> Workloads
    Users --> Traefik
    Traefik --> Workloads
    Prometheus -->|Collect metrics| Workloads
```

The figure illustrates the principal infrastructure relationships, not the physical placement of the services or all communication paths. The Manager's deployment tools also need access to the relevant infrastructure endpoints. Individual OpenFactory components use only the services required by their functionality.

A complementary perspective on the components that constitute the factory is provided in {doc}`/guide/managing/framework/big_picture`.

## The execution environment

Docker provides the container execution environment. In a distributed deployment, Docker Swarm manages the execution of services across the nodes of a cluster.

OpenFactory uses this environment to run its runtime services, connectors and applications. The Manager describes the desired services; the container infrastructure provides the mechanisms to schedule and run them.

The Administrator determines the capabilities and constraints of the execution environment, including available resources, connectivity and storage. The Manager takes these into account when composing the factory.

## The data infrastructure

Kafka and ksqlDB form the foundation of OpenFactory's event processing. Kafka provides the persistent event streams, while ksqlDB executes the processing definitions that derive queryable asset information from those streams.

OpenFactory also uses NATS for distributing live asset events to interested consumers. The NATS infrastructure is not a replacement for Kafka's persistent event storage.

The Administrator maintains the infrastructure services themselves. The Manager deploys the OpenFactory processing definitions, Asset Router and Asset Forwarders that make these services part of the OpenFactory runtime. Their respective functions are described in {doc}`/guide/managing/framework/openfactory_runtime`.

## Supporting infrastructure

Other infrastructure services are selected according to the capabilities required by the factory.

Traefik supports access to applications exposed through OpenFactory. Prometheus collects operational metrics when monitoring is configured. Applications may also require persistent storage or connectivity to external systems.

These services support specific capabilities. For example, a factory may acquire and process asset events without exposing a web interface. Operational monitoring is distinct from the core OpenFactory runtime, even though monitoring may be required by the organization responsible for the factory.

## Infrastructure placement and connectivity

The architecture does not require all infrastructure services to run inside the OpenFactory cluster or on dedicated hosts. An existing Kafka cluster or NATS infrastructure can be used when it meets the requirements of the intended deployment.

The Administrator must account for communication between the Manager's working environment, the deployed containers or services, the infrastructure endpoints and the equipment or external clients concerned. The physical location of a service is independent of its administrative responsibility.

For example, the Kafka endpoints must be accessible to the OpenFactory components that produce and consume events, not only to the Manager's working environment. Similarly, an exposed application must be reachable through the routing infrastructure, not necessarily directly from the user's network.

The detailed OpenFactory-specific infrastructure requirements are introduced in {doc}`infrastructure_requirements`. The next section considers the execution environments that can be used to host the OpenFactory components.
