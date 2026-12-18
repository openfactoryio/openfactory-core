# 1.7. Component dependencies

The preceding sections introduced the infrastructure, management tools, runtime components and factory-specific components of OpenFactory. These components have different responsibilities, but their deployment is not entirely independent: some components require others to be available before they can operate.

Understanding these dependencies helps establish a deployment sequence when creating a factory from scratch and identify which parts of the system need attention when a component is not operational.

## Infrastructure and configuration prerequisites

The starting point is the operational infrastructure described in {doc}`deployment_environment`.

Before deploying OpenFactory components, the Manager prepares the working environment on the designated Swarm manager node, installs OpenFactory Core and configures access to the available infrastructure.

The factory's Unified Namespace schema must also be defined and made available to the deployment tools before deploying devices and OpenFactory applications. This includes runtime components deployed as OpenFactory applications, such as the Metrics Registry and Asset Forwarder.

The configuration and preparation of the working environment are covered in Chapter 2, Factories as Code. The Unified Namespace is introduced in {doc}`../factories_as_code/unified_namespace`.

## Runtime dependencies

The OpenFactory runtime is built on top of the provided infrastructure. The following table summarizes the principal dependencies of its components.

| Component | Principal dependencies | Capability |
| --- | --- | --- |
| Kafka topic definitions | Operational Kafka cluster. | Streaming foundation |
| ksqlDB processing topology | Operational ksqlDB engine and the required Kafka topics. | Streaming foundation |
| Asset Router | NATS cluster configuration. | Asset fan-out |
| Asset Forwarders | OpenFactory runtime configuration, Kafka, ksqlDB and NATS infrastructure. | Asset fan-out |
| Metrics Registry | OpenFactory streaming foundation and runtime configuration. | Monitoring on standalone Docker |
| Prometheus integration | Reachable metrics endpoints and the discovery mechanism appropriate to the deployment environment. | Monitoring |

The Asset Router and Asset Forwarders must use a consistent description of the available NATS clusters. The router provides connection information; it does not forward asset events.

Although Prometheus is provided by the Administrator, automatic discovery of OpenFactory metrics targets requires Prometheus to be configured for the deployment environment. In standalone Docker, this requires a reachable Metrics Registry. In Docker Swarm, Prometheus uses Swarm task discovery instead.

## Factory-specific dependencies

Once the runtime capabilities required by the factory are available, equipment and applications can be integrated.

Monitoring infrastructure is not a general prerequisite for integrating equipment or deploying applications. Individual OpenFactory versions may, however, introduce specific deployment prerequisites, as illustrated by the standalone Docker connector deployment in {doc}`../factories_as_code/integrating_devices`.

For a device using an OPC UA or SHDR connector, the corresponding coordinator and gateways must be operational before device integration. If the device requires an adapter, the adapter must also be available to provide the expected communication interface.

Applications have dependencies according to their individual purpose. An application displaying the temperature of a physical machine, for example, requires the corresponding asset to provide temperature data. An application representing a virtual machine may publish its own data and does not require a separate connector.

An application exposing a web interface through OpenFactory requires the routing infrastructure to be available for browser access.

```{admonition} Dependencies and independent integration
:class: note

{fas}`network-wired` Runtime dependencies do not imply point-to-point integration between independent assets and applications. A dashboard may depend on the availability of temperature data from an asset, but it does not need to communicate directly with the physical device or its connector.
```

## From infrastructure to a functioning factory

A typical initial deployment can be organized into four stages:

```{mermaid}
flowchart LR
    Infra[Operational<br/>infrastructure]
    Config[OpenFactory configuration<br/>and UNS schema]
    Runtime[OpenFactory<br/>runtime]
    Factory[Devices and<br/>applications]

    Infra --> Config --> Runtime --> Factory
```

| Stage | Main activities |
| --- | --- |
| Prepare the infrastructure | The Administrator provides the operational infrastructure and the necessary connectivity and access permissions. |
| Prepare the factory configuration | The Manager installs Core on the designated manager node, configures OpenFactory and defines the UNS schema. |
| Deploy the runtime | Configure the required Kafka topics, initialize the processing topology, deploy the asset fan-out components and set up monitoring integration as required. |
| Build the factory | Deploy the required connectors, integrate equipment and deploy the applications that provide the desired factory capabilities. |

The stages describe a practical progression, not a mandatory total ordering of every individual service. Within each stage, the actual dependencies determine which components must be operational first. A component being deployed does not necessarily mean that it is ready to use.

For example, the Asset Router can be started once its NATS endpoints have been configured, while the Metrics Registry and Asset Forwarders deployed as OpenFactory applications also require the relevant OpenFactory configuration and streaming foundation. A device must not be integrated through a connector that is not yet ready to receive device integration requests.

## The deployment sequence in the SDK

In {doc}`/discover/hello_world`, the SDK's `spinup` command performed the initial infrastructure and runtime deployment automatically. The UNS schema had to be created before this command because the SDK also deploys OpenFactory applications as part of startup.

The [SDK startup script](https://github.com/openfactoryio/openfactory-sdk/blob/main/.devcontainer/features/infra/assets/spinup.sh) illustrates a concrete sequence for a local development environment. It starts the supporting infrastructure, creates Kafka topics, initializes the processing topology and deploys the fan-out and monitoring components.

In an actual factory, infrastructure provisioning is separate from these OpenFactory deployment tasks. The Manager maintains the OpenFactory configuration and deployment definitions as part of the factory description, allowing individual components to be deployed and managed according to their dependencies.

The following section introduces version consistency across these components, before Chapter 2 translates the framework into practical configuration and deployment workflows.
