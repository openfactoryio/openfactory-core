# What can I do with OpenFactory?

OpenFactory provides a foundation on which different kinds of industrial systems can be built. You do not need to implement all of these capabilities at once. A project may start with a single sensor and grow into a system that coordinates equipment across multiple production areas.

The following examples illustrate typical uses of OpenFactory. They are not a list of complete products included in the platform; some require applications or integrations to be developed for a particular factory.

## Connect a factory

```{admonition} Connecting assets
:class: note

{fas}`plug` Bring data from equipment with different communication interfaces into a common environment.
```

For example, a factory may have a CNC machine exposing MTConnect data and a sensor communicating through OPC UA. OpenFactory connectors can integrate supported equipment into a common asset model, allowing applications to work with data from both sources without implementing each industrial protocol themselves.

Additional adapters or connectors may be needed for equipment that is not directly supported.

## Observe a factory

```{admonition} Live monitoring
:class: note

{fas}`eye` Make the current state of equipment accessible to people and software.
```

A dashboard could show whether machines are available, their operating states and their latest measurements. A monitoring application could detect when a device stops reporting data.

OpenFactory provides access to asset state and live events. Dashboards and reporting applications determine how that information is presented and used. Together with data acquisition, alarms and supervisory commands, these capabilities form the basis of a SCADA system built with OpenFactory.

## Understand a factory

```{admonition} Stream processing
:class: note

{fas}`chart-line` Transform raw observations into information that is meaningful for a process.
```

An application might combine machine states and production events to calculate utilization, detect a temperature trend or identify a possible quality issue. Different applications can use the same source data independently, without requiring a dedicated connection to each machine.

## Coordinate a factory

```{admonition} Event-driven coordination
:class: note

{fas}`bolt` Use information produced by one asset or application to initiate an action elsewhere in the system.
```

For example, a temperature monitoring application could detect an abnormal measurement and publish an alarm. Another application could use that information to notify an operator or request a change in a supported controller.

Such actions must be designed and validated for the particular process. Machine-level protection, interlocks and safety functions remain the responsibility of the appropriate local systems.

## Deploy and evolve a factory

```{admonition} Factories as Code
:class: note

{fas}`code-branch` Describe the devices and software services that make up the digital factory using configuration files. These descriptions can be version-controlled and used to deploy, remove or update services.
```

For example, a team could introduce a new monitoring application in a test environment, review the configuration change and then deploy the same application to a production environment using an appropriate release procedure.

OpenFactory supports this workflow; it is the team's responsibility to establish its version-control, testing and approval processes.

## Test without physical equipment

```{admonition} Virtual testing
:class: note

{fas}`flask` Develop applications using virtual devices that simulate selected aspects of real equipment.
```

A developer could use a virtual temperature sensor to test an alarm application, including how it behaves when the temperature changes or the device becomes unavailable. A manager could use the same setup to demonstrate how the application will be deployed and used.

Simulation is a useful step before commissioning, but it does not replace validation on the actual equipment.

## Scale a factory

```{admonition} Scalability
:class: note

{fas}`network-wired` Grow the number of connected assets, processing applications and consumers of factory data without changing the fundamental model of the system.
```

A project that starts with one machine and one dashboard may grow into a factory with many production areas, multiple dashboards, analytical services and coordination applications. New consumers can use existing streams without adding a dedicated connection to every device. Ingestion, processing and distribution can be scaled independently as needed.

## Start with a small project

These use cases can be combined. A first project might connect a single sensor, display its readings and deploy a simple application that detects a condition of interest. More equipment and applications can be added as the project grows.

The [OpenFactory ecosystem](ecosystem.md) already includes example applications and virtual assets that can help you get started.
