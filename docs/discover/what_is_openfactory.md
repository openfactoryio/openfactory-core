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

## Designed to scale from the beginning

```{admonition} Scalable by design
:class: note

{fas}`network-wired` OpenFactory was engineered from the outset to support industrial systems that grow in both the number of assets producing data and the number of applications and users consuming it.
```

Machines, sensors, controllers and software applications can produce events. Dashboards, analytical applications, control applications and other services can consume them independently. Data ingestion, stream processing and data distribution can be scaled independently as demand grows.

For example, adding a hundred dashboards does not require a hundred new connections to each sensor. Adding new sensors does not require redesigning every application that uses their data.

Whether you are working with a handful of assets in a laboratory or designing a system with thousands of assets, the fundamental concepts, deployment tools and programming model remain the same. Infrastructure capacity and configuration grow with the system rather than requiring a fundamentally different software architecture.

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
