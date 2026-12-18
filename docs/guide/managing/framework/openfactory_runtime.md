# 1.4. The OpenFactory runtime

Installing OpenFactory Core makes the tools for managing a factory available. An operational OpenFactory system also requires a set of runtime components that provide the common services used by devices and applications.

These components are deployed and configured by the Manager on the infrastructure provided by the Administrator. Some are definitions deployed into existing infrastructure services, while others run as containerized services on the OpenFactory cluster.

## Runtime components

| Component | Purpose |
| --- | --- |
| Kafka topic definitions | Establish the persistent event streams used by OpenFactory. |
| ksqlDB processing topology | Derive current asset state and other queryable information from the event streams. |
| Asset Forwarder | Forward asset events from Kafka to the NATS messaging infrastructure. |
| Asset Router | Determine which NATS cluster serves a particular asset. |
| Metrics Registry | Enable HTTP discovery of registered metrics endpoints in standalone Docker deployments. |

The Kafka topics and ksqlDB processing topology form the streaming foundation of OpenFactory. The Asset Forwarder and Asset Router provide the OpenFactory-specific components of the asset fan-out layer. The Metrics Registry supports monitoring in standalone Docker deployments.

The streaming foundation and the asset fan-out layer constitute the core OpenFactory runtime established in this guide. Monitoring is an additional capability and is not required for the operation of the core runtime.

## The streaming foundation

### Kafka topics

Assets publish events describing observations and changes in their state. The main OpenFactory asset stream is stored in the Kafka topic `ofa_assets`. Events are keyed by the asset UUID, allowing events associated with an individual asset to be processed in order within its Kafka partition.

Additional topics are used for derived streams and runtime information, such as asset availability, Unified Namespace mappings and device-to-connector associations.

Kafka provides the persistence and transport mechanisms for these events. The OpenFactory topic definitions determine how these mechanisms are used by the framework.

The Manager configures the topics required by OpenFactory, including their partitioning and retention characteristics, in coordination with the Administrator and within the capabilities of the provided Kafka cluster.

### The ksqlDB processing topology

The asset event stream contains successive observations and changes, rather than a single record representing the current state of each asset.

The OpenFactory processing topology uses ksqlDB to derive queryable representations from this stream. These include asset attributes, asset availability, asset types and information organized according to the Unified Namespace.

```{mermaid}
flowchart LR
    Events[(Kafka asset events)] --> Processing[OpenFactory processing topology<br/>ksqlDB]
    Processing --> State[Derived asset state]
```

For example, a temperature sensor publishes successive temperature measurements. The event stream retains these measurements according to the configured retention policy, while the derived asset state provides access to the latest known temperature.

```{admonition} Events and state
:class: note

{fas}`database` Kafka is the system of record for OpenFactory events. The state exposed through ksqlDB is derived from those events. It is not an independent source of truth.
```

The processing definitions are provided by OpenFactory Core and deployed using `ofa setup-kafka`. The required Kafka topics must be configured before initializing the processing topology. The deployment procedure is covered in the next chapter, Factories as Code.

The [processing topology definitions](https://github.com/openfactoryio/openfactory-core/tree/main/openfactory/resources/ksql) provide a more detailed view of the streams and tables. The architectural principles are described in {doc}`/architecture/ofa_architecture`.

## The asset fan-out layer

Many applications may need to observe the same asset at the same time. A factory dashboard, an alarm application and an analytics service, for example, may all be interested in the temperature of a particular machine.

The asset fan-out layer enables live asset events to be distributed to interested consumers independently of the streaming backbone's event storage and processing functions. It uses NATS as the underlying messaging infrastructure.

### Asset Forwarder

The Asset Forwarder consumes asset events from Kafka and publishes them to the appropriate NATS cluster. Consumers can subscribe to the events of the assets they are interested in without establishing individual connections to the Kafka asset stream.

Asset Forwarders are scalable. Their deployment is aligned with the partitioning of the Kafka asset stream, so that the consumption of asset events can be distributed across forwarders. Adding consumers does not require adding a dedicated forwarder for each consumer.

### Asset Router

A larger factory may distribute asset events across multiple NATS clusters. The Asset Router determines which NATS cluster is responsible for a given asset and provides the corresponding connection information to consumers.

The router and the forwarders must use a consistent configuration of the available NATS clusters so that consumers can subscribe to the same cluster to which the forwarders publish the asset events.

```{mermaid}
:config: {"block": {"padding": 25}}

block-beta
    columns 4

    space:3 Router["Asset Router"]
    space:4
    Kafka[("Kafka<br/>asset stream")] Forwarder["Asset<br/>Forwarders"] NATS["NATS messaging<br/>infrastructure"] Consumers["Asset event<br/>consumers"]

    Kafka --> Forwarder
    Forwarder --> NATS
    NATS --> Consumers

    Consumers -- "Route lookup" --> Router
    Router --> Consumers
```

The solid arrows represent the delivery of asset events. The dashed arrows represent the lookup of the NATS connection information. The Asset Router does not relay the asset events; these are delivered through NATS.

```{admonition} Independent scaling
:class: note

{fas}`network-wired` The streaming backbone and the asset fan-out layer can be scaled independently according to their respective workloads. The number of consumers does not determine the number of Kafka partitions.
```

The Manager deploys and configures the Asset Forwarders and Asset Router using the NATS infrastructure provided by the Administrator. The role of NATS itself is introduced in the following section.

## Metrics discovery

OpenFactory components may expose metrics describing their operation, such as the rate of processed events or the number of connected devices.

OpenFactory supports automatic discovery of the metrics endpoints exposed by its applications. The discovery mechanism used by Prometheus, the external metrics collection service, depends on the deployment environment.

In standalone Docker deployments, metrics endpoint registrations are maintained through Kafka and ksqlDB. The OpenFactory Metrics Registry makes these endpoints available to Prometheus through HTTP service discovery. When an application is removed, its metrics endpoints are deregistered.

In Docker Swarm deployments, OpenFactory configures service labels based on the metrics declared in the application definition. Prometheus uses Swarm task discovery to discover the metrics endpoints of individual running application replicas. The Metrics Registry is not required for this discovery mechanism.

```{mermaid}
flowchart LR
    subgraph Docker["Standalone Docker"]
        direction TB
        Registry[Metrics Registry]
        Containers[Application containers]
    end

    subgraph Swarm["Docker Swarm"]
        direction TB
        Discovery[Swarm task discovery]
        Tasks[Application tasks]
    end

    Prometheus[Prometheus] -->|Discover targets| Registry
    Prometheus -->|Discover targets| Discovery
    Prometheus -->|Collect metrics| Containers
    Prometheus -->|Collect metrics| Tasks
```

In both environments, Prometheus collects metrics directly from the individual application instances. The Metrics Registry does not itself collect or store the time series of application metrics.

The Manager configures monitoring according to the deployment environment, in coordination with the Administrator who provides the Prometheus infrastructure. For further information on the registry-based discovery mechanism, see {doc}`/api/monitoring/index`.

## Runtime components in the SDK environment

In {doc}`/discover/hello_world`, the SDK's `spinup` command created the required Kafka topics, deployed the ksqlDB processing topology and started the asset fan-out and monitoring components.

These components made it possible to deploy and inspect the virtual production machine without configuring the runtime individually.

In an actual factory, the Manager performs these OpenFactory deployment and configuration tasks on the infrastructure provided by the Administrator. The deployment definitions are maintained as part of the factory description.

The following section introduces the supporting infrastructure services used by the OpenFactory runtime and explains their role in an operational deployment.
