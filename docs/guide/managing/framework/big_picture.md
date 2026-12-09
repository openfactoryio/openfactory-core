# 1.1. The big picture

An OpenFactory system brings together physical equipment, software services, event streaming infrastructure and applications. Its composition and configuration are described through version-controlled definitions, following the Factories as Code approach.

From the Manager's perspective, five fundamental building blocks need to be considered.

```{mermaid}
flowchart TB
    Repos["Repositories<br/>Factory description"]
    Physical["Physical factory"]
    Users["Users and external applications"]

    subgraph Managed["Manager — OpenFactory system"]
        direction TB
        Cluster["OpenFactory cluster<br/>Runtime services, connectors, applications"]
        Topology["OpenFactory streaming topology<br/>Event streams and derived state"]
        Cluster <--> Topology
    end

    Infra["Administrator — Infrastructure<br/>Docker Swarm, Kafka, ksqlDB and supporting services"]

    Repos -->|Defines deployment| Managed
    Physical <-->|Equipment integration| Cluster
    Users <-->|Access and interaction| Cluster
    Managed -.- Infra
```

The diagram illustrates the composition of an OpenFactory system and the division of responsibilities, rather than its internal data flows. A more detailed architectural perspective is provided in the {doc}`/architecture/ofa_overview` and {doc}`/architecture/ofa_responsability_boundaries`.

## The physical factory

The physical factory consists of machines, sensors, actuators, controllers and other industrial equipment.

The Manager identifies the equipment to be integrated, determines how it communicates and defines its representation within OpenFactory.

Physical equipment is represented through assets, providing a common abstraction independently of the underlying communication protocols.

## The OpenFactory cluster

The OpenFactory cluster hosts the software services that constitute the operational factory.

These include:

- OpenFactory runtime services.
- Connectors for integrating physical equipment.
- Applications for monitoring, processing, visualization and coordination.

The Manager determines which services are required, defines their configuration and manages their deployment and lifecycle.

The underlying container orchestration infrastructure is provided by the Administrator.

## The streaming backbone

The Kafka cluster provides the common data backbone through which OpenFactory components exchange information.

OpenFactory defines the event streams and processing topology required to represent assets, compute their current state and organize factory information.

The Manager is responsible for configuring and deploying this OpenFactory-specific topology, but not for installing or administering Kafka or ksqlDB themselves.

## The repositories

The description of a factory is maintained independently of its running deployment.

Repositories contain or reference the resources required to deploy and maintain the factory:

- Factory configuration and deployment definitions.
- Unified Namespace schema.
- Device definitions and asset models.
- Application definitions.
- Versioned container images.

These resources establish the basis for reproducible deployments, controlled modifications and collaborative factory management.

The Manager maintains the factory description and selects the software components and versions required by the factory.

## Users and external applications

The operational factory exposes information and capabilities to operators, engineers, analysts and external systems.

Dashboards, APIs and other applications provide access to factory data and enable interactions with assets through OpenFactory.

The Manager selects, configures and deploys the applications required to support these interactions.

## From infrastructure to an operational factory

The Manager's responsibility is to bring these building blocks together into a functioning OpenFactory system.

The infrastructure provides the technical foundation. The factory description determines what is deployed, which equipment is integrated, how information is organized and which capabilities are made available.

This distinction between the deployment environment and the factory description is fundamental to OpenFactory and its Factories as Code approach.

The following sections introduce the individual components of the framework and their respective roles in an operational factory.
