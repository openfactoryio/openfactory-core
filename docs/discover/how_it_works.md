# How does OpenFactory work?

Consider a simple example: a temperature sensor measures a manufacturing process. A monitoring application displays the measurements, while another application detects when the temperature exceeds a chosen threshold.

In a conventional point-to-point integration, each application might need to know how to communicate with the sensor. In OpenFactory, the sensor is represented as an asset, and its observations become events that can be used by multiple applications.

## Assets: the building blocks of a factory

```{admonition} Assets
:class: note

{fas}`cube` An asset is a physical or logical entity represented in OpenFactory. A machine, sensor, controller or software application can all be assets.
```

Each asset has a unique identifier (its UUID) and can expose attributes, which describe its state, measurements or other information. Some assets also expose methods or command interfaces through which they can receive requests to perform actions.

For our example, the sensor asset could expose a temperature measurement and its availability. An alarm application could itself be an asset with an attribute indicating whether an alarm is active.

## Connectors: integrating physical equipment

```{admonition} Protocol integration
:class: note

{fas}`plug` Industrial equipment communicates through different protocols. Connectors handle these protocol-specific interactions and translate observations into the OpenFactory asset model. Where supported, they also translate commands back into requests understood by the equipment.
```

This separation allows the applications in our example to focus on temperature and alarm logic, rather than on the details of the sensor's communication protocol.

## Events: a common way to exchange information

```{admonition} Event streams
:class: note

{fas}`stream` When the sensor produces a measurement, OpenFactory represents the observation as an event. Events form streams that applications can consume as new observations arrive.
```

The monitoring application and alarm application can use the same stream independently. The alarm application can publish its own observations, allowing other applications to react to changes in the alarm state.

```{mermaid}
flowchart LR
    Sensor[Temperature sensor] -->|Measurements| Connector[Connector]
    Connector -->|Asset events| Stream[(Event streams)]
    Stream --> Dashboard[Monitoring application]
    Stream --> Alarm[Alarm application]
    Alarm -->|Alarm events| Stream
```

This diagram shows a conceptual data flow, not a physical deployment topology. The two applications do not need a dedicated connection to the sensor or to each other.

An application may need to know the latest temperature rather than process every event. OpenFactory also provides access to **current asset state**, which is derived from the event streams. Retained events can be used to reconstruct state or analyze past behavior, subject to the configured retention and processing policies.

## The Unified Namespace: organizing the factory

```{admonition} Unified Namespace
:class: note

{fas}`sitemap` An asset's UUID identifies it uniquely. The Unified Namespace (UNS) provides additional context by organizing assets and their attributes according to a structure defined for the factory.
```

For example, a factory may organize assets according to their area, workcenter and station:

```text
Demofactory/
  Machining/
    WC001/
      Station01/
        TemperatureSensor/
          Temperature
```

This illustrative structure helps people and applications understand where a measurement belongs. The namespace is defined through a schema appropriate to the factory; it is not restricted to the hierarchy shown here.

## Declarative deployment: defining what runs

```{admonition} Declarative deployment
:class: note

{fas}`code-branch` To integrate the sensor and deploy the applications, OpenFactory uses configuration files, typically written in YAML. These describe the devices, applications and their deployment settings.
```

A team can keep these definitions in version control and use OpenFactory's deployment tools to deploy the corresponding services. Changes to definitions can be reviewed and tested before they are applied.

This is how the asset model and event-driven architecture connect to the idea of Factories as Code.

## Independent scalability

```{admonition} Scale where needed
:class: note

{fas}`network-wired` Different parts of an OpenFactory system can be scaled according to their respective workloads.
```

OpenFactory separates the acquisition, processing and distribution of asset events into distinct architectural layers. The following figure illustrates the independent scaling of the services along the data path from physical equipment to applications and users.

```{figure} images/independent_scalability.svg
:alt: Seven physical devices feed three gateways, which publish to a Kafka backbone with two partitions and two corresponding Asset Forwarders. Five NATS nodes distribute live events to twelve consumers. Blue denotes acquisition, purple denotes event streaming and forwarding, and green denotes distribution.
:width: 540px
:align: center

Independent scalability of data acquisition, event streaming and data distribution.
```

Each layer addresses a different aspect of system growth:

| Growing demand | Scaling mechanism |
| --- | --- |
| More physical equipment or higher acquisition workload | Deploy additional gateway instances. |
| Higher event throughput | Increase Kafka capacity and partitioning as required. |
| More data processing | Increase stream-processing capacity. |
| More events to forward | Deploy additional Asset Forwarders, in alignment with Kafka partitions. |
| More applications, users or subscriptions | Increase NATS serving capacity through additional nodes or clusters. |

The component counts in the figure are illustrative, not prescribed deployment ratios. Gateways publish to the Kafka asset stream and are not tied to individual partitions. Asset Forwarders scale in alignment with Kafka partitions; the number of gateways and the capacity of the NATS infrastructure are determined independently. Stream processing is not shown in the figure and can be scaled according to its own computational requirements.

Applications can also be event producers and can publish directly to the streaming backbone without passing through a device gateway.

Increasing the number of consumers of existing asset events does not require additional connections to the physical equipment. Similarly, integrating additional equipment does not necessarily require increasing the capacity of the data distribution layer. Each layer can therefore be dimensioned and scaled according to its own workload, subject to the capacity required to handle the resulting data flows.

A small installation and a large distributed deployment use the same asset model, programming model and deployment mechanisms. What changes is the capacity and configuration of the underlying services.

## What makes this possible?

Underneath these concepts, OpenFactory uses a persistent streaming backbone (Kafka), stream processing (including ksqlDB), containerized services (Docker or Docker Swarm, depending on the deployment) and a serving layer using NATS for scalable distribution of asset data. The infrastructure and its operational guarantees must be provided by the deployment environment.

You do not need to master all these technologies to use OpenFactory. Which ones you need to understand depends on your role.

For more detail, see the [OpenFactory Architecture](../architecture/ofa_architecture.md), [Event-Sourced Industrial Control](../architecture/ofa_event_sourced.md) and [Terminology Glossary](../architecture/ofa_glossary.md).
