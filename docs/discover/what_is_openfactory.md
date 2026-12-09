# What is OpenFactory?

**OpenFactory is a deployment and coordination framework for the physical world.**

OpenFactory is not primarily about connecting machines. It is about making industrial systems composable, programmable and evolvable.

- **Composable:** Industrial systems are built by combining independent assets and applications.
- **Programmable:** Industrial behavior and coordination can be defined through software.
- **Evolvable:** New equipment, applications and capabilities can be introduced without redesigning the entire system.

Engineered from the outset for distributed operation at scale, OpenFactory brings modern software engineering and DevOps principles to the physical world, making industrial systems easier to define, deploy, test, operate and evolve.

## Why do we need OpenFactory?

Imagine a factory with machines from several manufacturers. Some are modern, others have been in service for decades. Each machine has its own way of communicating, its own configuration and often its own software.

Connecting a temperature sensor to a dashboard may be straightforward. Connecting hundreds of machines, combining their data, deploying applications that react to that data, and maintaining the resulting system over many years is a different problem.

As the factory evolves, new questions arise:

- How can we integrate new equipment without modifying every existing application?
- How can we reproduce a working configuration in another factory?
- How can we test a new application before connecting it to real equipment?
- How can we deploy changes consistently and understand what has changed?
- How can independent machines and applications cooperate as part of one system?

OpenFactory addresses these questions by providing a common framework for integrating assets, exchanging data and deploying the services that make use of that data.

## Bringing software engineering to the factory

```{admonition} Factories as Code
:class: note

{fas}`code-branch` Modern software teams describe their systems in configuration files, track changes in version control, test their software before deployment and monitor it while it runs.
```

OpenFactory applies the same ideas to the digital representation and operation of a factory. Devices and applications are described in configuration files that can be stored in Git, reviewed and reused. Services are deployed from these descriptions. Virtual devices can be used to test applications without requiring the corresponding physical equipment.

The aim is not to turn a physical machine into software, but to make its integration into the wider industrial system as reproducible and manageable as software.

This is the idea behind *Factories as Code*.

## From data to information to action

```{admonition} Event-driven coordination
:class: note

{fas}`bolt` Connecting equipment is only the beginning. OpenFactory is designed around a continuous flow of information.
```

1. Assets produce data, such as measurements or changes in operating state.
2. Applications transform that data into useful information, such as an alarm or a production indicator.
3. Applications can use that information to initiate actions, where the connected equipment supports them.

This allows a factory to be viewed not simply as a collection of isolated machines, but as a system of interacting assets and services.

## Bringing industrial logic together

```{admonition} A common environment for industrial logic
:class: note

{fas}`layer-group` OpenFactory brings factory-level coordination logic into a common software environment while preserving distributed execution.
```

In a conventional industrial installation, the logic responsible for coordinating equipment and processes may be distributed across PLC programs, SCADA scripts, database procedures, custom software and manually configured integrations.

As the factory evolves, understanding, modifying and maintaining its overall behavior can become increasingly difficult. Introducing a new industrial capability may require changes to several otherwise independent systems.

OpenFactory provides a common environment in which industrial coordination logic can be implemented through applications operating on a shared asset model and continuous streams of events.

For example, an application coordinating several machines does not need to implement their individual communication protocols or distribute its coordination logic across their controllers. It can interact with their OpenFactory asset representations and implement the coordination logic as an independent software component.

| Conventional industrial installation | OpenFactory approach |
| --- | --- |
| Coordination logic distributed across PLC programs, SCADA scripts, database procedures and custom software. | Coordination logic implemented in a common software environment using shared assets and event streams. |
| Changes may require modifications in several heterogeneous systems. | Changes can be introduced as independent applications or updates in one coherent environment. |
| Overall behavior can be difficult to understand and maintain. | Behavior is easier to understand, test, version and evolve. |

This approach makes industrial coordination logic easier to understand, develop, test, maintain and evolve using established software engineering practices.

Centralizing the management of industrial logic does not imply centralized execution. Individual applications remain independent services that can be deployed and scaled across the OpenFactory cluster.

Local machine control, time-critical operations and safety functions remain the responsibility of the appropriate industrial controllers and safety systems.

## Designed to evolve

```{admonition} Continuous evolution
:class: note

{fas}`seedling` A factory is never a finished system. OpenFactory provides a foundation on which industrial systems can evolve continuously.
```

Establishing the digital infrastructure of a factory requires an initial investment. The objective of OpenFactory is to make subsequent changes easier by providing a common environment for integrating equipment, deploying applications and defining industrial coordination logic.

Once the framework is in place:

- New equipment can make its data available to existing applications.
- New applications can use information from already integrated equipment.
- Existing applications can be replaced or extended independently.
- New industrial capabilities can be created by combining existing assets and applications.

### Integrate once, use many times

The value of an integration is not limited to the application that initially motivated it.

Consider a sensor initially integrated into OpenFactory to provide measurements to a monitoring dashboard. Later, these same measurements may be used by an alarm application, a quality analysis application, a process optimization application or a production coordination application.

```{mermaid}
flowchart LR
    Sensor[Sensor] --> Gateway[Gateway]
    Gateway --> OFA["OpenFactory<br/>Shared asset events"]
    OFA --> Dashboard["Monitoring<br/>dashboard"]
    OFA --> Alarm["Alarm<br/>application"]
    OFA --> Quality["Quality<br/>analysis"]
    OFA --> Optimization["Process<br/>optimization"]
    OFA --> Coordination["Production<br/>coordination"]

    classDef existing fill:#e6ebf7,stroke:#6488bf,color:#111827
    classDef added fill:#e4f2ec,stroke:#479b80,color:#111827
    class Sensor,Gateway,OFA,Dashboard existing
    class Alarm,Quality,Optimization,Coordination added
```

The blue components represent the initial integration. The green components represent new capabilities that reuse the existing data.

Introducing these applications does not require additional connections to the sensor or repeated acquisition of the same measurements. The original data acquisition remains unchanged, regardless of how many applications consume the resulting events.

Additional consumption requirements are handled by the data distribution layer, which can be scaled independently of data acquisition. Additional applications may require additional computing and messaging resources, but consuming existing measurements does not increase the acquisition workload on the sensor or its gateway.

Each new integration therefore enriches the possibilities offered by the entire system, including future applications that were not even considered when the integration was initially implemented.

Rather than repeatedly building isolated solutions to individual problems, OpenFactory enables the digital system of a factory to evolve incrementally, preserving and building upon previous investments.

The objective is not to eliminate the engineering effort required to introduce new functionality, but to reduce the integration effort associated with each successive change.

## Designed to scale from the beginning

```{admonition} Scalable by design
:class: note

{fas}`network-wired` OpenFactory was engineered from the outset to support independent growth in data production, data processing and data consumption.
```

A factory can grow in several different ways. More equipment may be integrated, more data may be generated, more sophisticated processing may be introduced, or more applications and users may consume the available information.

These different types of growth do not necessarily occur together.

OpenFactory separates data acquisition, event streaming, data processing and data distribution into independently scalable layers. Additional resources can therefore be allocated where demand increases, without unnecessarily scaling the other parts of the system.

Whether working with a handful of assets in a laboratory or designing a distributed system with thousands of assets, the fundamental concepts, deployment tools and programming model remain the same.

The architecture does not need to be redesigned as the factory grows. Its capacity can be adapted to the evolving requirements of the factory.

For a closer look at the independent scaling mechanisms, see [How does OpenFactory work?](how_it_works.md).

## Is OpenFactory a SCADA system?

```{admonition} SCADA and beyond
:class: note

{fas}`desktop` SCADA is one of the systems you can build with OpenFactory.
```

OpenFactory provides the foundation for the fundamental capabilities of Supervisory Control and Data Acquisition (SCADA): acquiring industrial data, monitoring and visualizing equipment, generating alarms and performing supervisory control.

Its scope goes beyond SCADA. OpenFactory also provides a framework for developing, deploying, testing and coordinating industrial applications and assets within a scalable, event-driven environment. A SCADA system is therefore one possible realization of OpenFactory, alongside many other kinds of industrial applications.

This does not mean that every feature of a commercial turnkey SCADA product is available out of the box. Operator interfaces, alarm workflows and other application-specific functions are provided by applications suited to the factory's needs.

## How OpenFactory relates to existing industrial systems

OpenFactory can be used to build monitoring systems, dashboards, industrial data pipelines and coordination applications. It is not a complete, ready-made solution for every one of these tasks.

| Existing system or technology | How OpenFactory relates to it |
| --- | --- |
| PLC and machine controller | Integrates with equipment and enables higher-level coordination; does not replace local machine control or safety functions. |
| SCADA and HMI | Provides the foundation for supervisory control, data acquisition, visualization and operator interfaces through OpenFactory applications. |
| MES and ERP | Can exchange information with manufacturing and enterprise systems; does not provide a complete MES or ERP. |
| Industrial IoT platform | Shares the objective of connecting industrial equipment, with particular emphasis on event-driven coordination and reproducible deployment. |
| Container orchestration and streaming infrastructure | Uses these technologies to run services and exchange events; does not replace them. |

OpenFactory connects physical equipment with a programmable environment in which industrial applications can be developed, deployed and coordinated. It builds on external computing and streaming infrastructure, while local machine control and safety functions remain the responsibility of appropriate industrial controllers and safety systems.

For the vision behind the project, read the [OpenFactory Manifesto](../MANIFESTO.md). For a technical perspective, see the [OpenFactory Overview](../architecture/ofa_overview.md).
