# 1.6. Building a factory

The OpenFactory runtime provides the common mechanisms for representing assets, processing events and distributing information. A factory acquires its specific functionality through the equipment integrated into OpenFactory and the applications deployed on the cluster.

The Manager determines which equipment needs to be integrated, which connectors are required and which applications provide the desired factory capabilities.

## The building blocks of a factory

| Component | Role in the factory |
| --- | --- |
| Device | Physical equipment integrated into OpenFactory and represented as an asset. |
| Connector | Bridges an industrial communication protocol and the OpenFactory asset model. |
| Adapter | Provides protocol compatibility when equipment cannot communicate directly with a supported connector. |
| Application | Provides a software capability, such as visualization, analytics or coordination. |

These components are selected according to the needs of the factory. A factory does not need every available connector or application.

## Devices

A device may be a machine, sensor, actuator or controller. It exists independently of the OpenFactory deployment and communicates through an industrial protocol.

Integrating a device requires information about its communication interface and a description of how it is represented within OpenFactory. Its definition specifies its identity, its location in the Unified Namespace and the configuration required by the selected integration mechanism.

The device definition is part of the factory description. Deploying a device in OpenFactory means establishing its integration into the system, not installing or starting the physical equipment itself.

The asset representation of a device makes its information available independently of its communication protocol. The Unified Namespace is introduced in {doc}`../factories_as_code/unified_namespace`. The asset model is described in more detail later in this guide.

## Connectors and adapters

Connectors handle the interaction with industrial equipment. They translate device data into OpenFactory asset events and, where supported by the integration, translate commands into requests understood by the equipment.

A connector is selected according to the protocol used by the equipment. For example, the [OpenFactory Connectors](https://github.com/openfactoryio/openfactory-connectors) project provides OPC UA and SHDR connectors. If equipment does not expose a supported interface, an adapter may be used to translate its communication protocol into one supported by a connector.

### Coordinators and gateways

The OPC UA and SHDR connectors are composed of two types of services:

| Service | Responsibility |
| --- | --- |
| Coordinator | Receives device integration requests and manages the assignment of devices to gateways. |
| Gateway | Communicates with assigned devices and publishes normalized asset events to Kafka. |

Both the coordinators and gateways of these connectors are deployed as OpenFactory applications. Their purpose, however, is device integration rather than factory-specific application logic.

Several gateways may be deployed for a given protocol, allowing device integration to scale according to the needs of the factory. The Manager configures the connector services and defines the devices to be integrated. The coordinator manages their assignment to the gateways.

An initial device integration procedure is presented in {doc}`../factories_as_code/integrating_devices`. Detailed equipment integration procedures and connector configuration are addressed later in this guide.

## Applications

Applications provide software capabilities that use or extend the information and operations available through OpenFactory. An application may display machine status, detect abnormal conditions, coordinate production operations or integrate an external system.

OpenFactory applications can themselves be assets. They can expose attributes and methods, and interact with other assets through OpenFactory.

The Manager selects existing applications according to the needs of the factory and defines their deployment configuration. The configuration identifies the container image, the application identity and the runtime parameters, such as networks, storage and application exposure.

The [OpenFactory Apps](https://github.com/openfactoryio/openfactory-apps) repository provides examples of deployable applications. Applications may also be developed specifically for a factory or provided by third parties.

```{admonition} Deploying and developing applications
:class: note

{fas}`code` Deploying an existing application does not require application programming. The Application Developer provides the software capability, while the Manager defines how it is deployed and used in the factory.
```

An initial application deployment procedure is presented in {doc}`../factories_as_code/deploying_applications`. The application configuration format is described in {doc}`/guide/applications/definition`.

## Combining equipment and applications

Consider a temperature sensor integrated through an OPC UA connector. A dashboard displays the temperature, while an alarm application observes the same asset and detects when the temperature exceeds a configured threshold.

```{mermaid}
flowchart LR
    Sensor[Temperature sensor] --> Connector[OPC UA connector]
    Connector --> OFA[OpenFactory]
    OFA <--> Dashboard[Dashboard]
    OFA <--> Alarm[Alarm application]
```

This diagram represents the logical integration of independent components, not their physical deployment topology. The dashboard and alarm application interact with the sensor through OpenFactory rather than establishing their own connections to the physical device. The alarm application can also publish its own state as asset data, making it available to other applications.

```{admonition} Independent integration
:class: note

{fas}`network-wired` Integrating a device and deploying an application are independent operations. A new application can use information from an existing asset without modifying the device integration or establishing a dedicated connection to that device.
```

The Manager can therefore progressively extend the factory by integrating additional equipment and deploying new applications. These components use the same OpenFactory runtime and asset model.

The virtual production machine introduced in {doc}`/discover/hello_world` illustrates another possibility: an application may represent a simulated device directly, without requiring a separate physical device or connector. The [OpenFactory Virtual Assets](https://github.com/openfactoryio/openfactory-virtual-assets) project also provides simulated equipment that can be used to explore device integration through connectors.

The following section examines the dependencies between the components of an OpenFactory deployment.
