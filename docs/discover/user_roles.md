# Who uses OpenFactory?

Building a connected factory involves different kinds of work. Someone must provide the computing environment, someone must define which devices and applications belong to the factory, and someone must develop the applications that make the factory useful.

OpenFactory documentation distinguishes three main roles: **Administrator**, **Manager** and **Application Developer**. These roles describe responsibilities, not job titles or built-in permission levels. One person may fulfill all three roles, especially in a laboratory or small factory.

## OpenFactory Administrator

> {fas}`server` *I make sure the platform works.*

The Administrator provides and maintains the environment in which OpenFactory operates. The Administrator is concerned primarily with the infrastructure and platform services, rather than the logic of individual industrial applications.

Typical responsibilities include:

- Preparing the computing, networking and storage environment.
- Configuring the streaming backbone, container runtime and OpenFactory platform services.
- Providing the connectivity and configuration needed by Managers and Application Developers.
- Monitoring platform health, managing access and planning updates and recovery.
- Scaling infrastructure capacity as the number of producers, consumers and processing services grows.

An Administrator may be an IT or OT infrastructure specialist, a system administrator or an engineer responsible for an industrial computing environment.

**The result of the Administrator's work:** an operational OpenFactory environment that other people can use.

## OpenFactory Manager

> {fas}`industry` *I define what runs in my factory.*

The Manager is responsible for the composition of the factory within OpenFactory: the devices that are integrated, how assets are organized and the applications that are deployed.

Typical responsibilities include:

- Describing devices and applications using configuration files.
- Organizing assets within the factory's Unified Namespace.
- Deploying, inspecting, updating and removing devices and applications.
- Selecting existing applications and coordinating their deployment with factory requirements.
- Checking that the deployed assets and applications behave as expected.

A Manager may be an automation engineer, system integrator or other person responsible for the digital configuration of a factory. The term does not necessarily refer to a production manager or a management position in the organization.

The Manager is not required to write application code to deploy and use an existing application. As the factory grows, the Manager continues to use the same asset model and deployment tools.

**The result of the Manager's work:** a configured and functioning digital factory.

## OpenFactory Application Developer

> {fas}`code` *I develop what the factory can do.*

The Application Developer creates software that uses OpenFactory to interact with assets and other applications. This software might monitor equipment, process events, expose a user interface, integrate an external system or coordinate a manufacturing process.

Typical responsibilities include:

- Developing applications using the OpenFactory application framework or relevant interfaces.
- Reading asset data, processing events and publishing application attributes.
- Defining callable methods and issuing supported commands when needed.
- Testing applications against simulated assets and a development environment.
- Packaging applications as deployable container images and providing configuration examples and usage documentation.

An Application Developer may be a software engineer, automation engineer, researcher or data scientist. They can develop and test applications using the OpenFactory SDK without administering a production factory. The same application programming model applies to small development environments and large distributed factories.

**The result of the Application Developer's work:** a tested, deployable software capability that a Manager can integrate into a factory.

## How the roles work together

Imagine that a factory needs temperature monitoring for a new production area.

1. The Administrator provides a functioning OpenFactory environment and the necessary infrastructure connectivity.
2. The Manager defines the temperature sensor, places it in the Unified Namespace and deploys it using the appropriate connector.
3. The Application Developer creates and tests an alarm application using a virtual sensor, and provides a versioned container image and deployment configuration.
4. The Manager deploys the application in the factory and verifies that it works with the intended sensor.
5. The Administrator, Manager and Application Developer cooperate when diagnosing issues or introducing changes, according to their respective responsibilities.

```{mermaid}
flowchart TD
    Admin[Administrator] -->|Provides| Platform[OpenFactory environment]
    Dev[Application Developer] -->|Provides| App[Deployable applications]
    Platform --> Manager[Manager]
    App --> Manager
    Manager -->|Defines and deploys| Factory[Digital factory: assets and applications]
```

The diagram illustrates the division of responsibilities, not an organizational hierarchy or a mandatory deployment workflow.

## Which role should I start with?

| If your main goal is to... | Start as a... |
| --- | --- |
| Set up or maintain OpenFactory infrastructure | Administrator |
| Connect equipment and deploy existing applications | Manager |
| Create new software capabilities | Application Developer |
| Explore OpenFactory in a laboratory or on your own computer | Any or all of the three roles |

Operators, analysts and other factory users may also interact with the dashboards, interfaces and services built on OpenFactory without directly using its deployment or development tools.

Once you identify the role that best matches your objective, the corresponding resources in the [OpenFactory ecosystem](ecosystem.md) will help you choose where to begin.
