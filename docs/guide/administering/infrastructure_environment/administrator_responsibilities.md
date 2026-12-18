# 1.1. The Administrator's responsibilities

The Administrator provides and maintains the computing environment and infrastructure services on which OpenFactory operates. The objective is to establish an environment in which the Manager can deploy and operate a factory using the OpenFactory tools.

OpenFactory deliberately relies on established infrastructure technologies rather than providing its own infrastructure management platform. The architectural reasons for this separation are described in {doc}`/architecture/ofa_responsability_boundaries`.

## Infrastructure and factory responsibilities

As introduced in {doc}`/discover/user_roles`, the Administrator and the Manager are responsible for different aspects of the same system.

| Area | Administrator | Manager |
| --- | --- | --- |
| Container infrastructure | Provides and maintains Docker or a Docker Swarm cluster. | Defines and deploys the services and applications of the factory. |
| Networking | Provides the underlying connectivity, addressing constraints and network policies. | Creates the virtual Docker networks required by the factory and configures how services use them. |
| Streaming infrastructure | Provides and maintains Kafka and ksqlDB. | Defines the Kafka topics required by OpenFactory and deploys its stream processing topology. |
| Live event distribution | Provides the NATS infrastructure. | Deploys and configures the Asset Router and Asset Forwarders. |
| Application access | Provides the routing infrastructure, DNS and infrastructure-level security mechanisms. | Defines which applications are exposed and how they are routed. |
| Monitoring | Provides and maintains the metrics collection infrastructure, when required. | Configures OpenFactory's factory-specific monitoring integration. |
| Storage | Provides storage services and establishes policies for their use. | Configures the use of storage by individual OpenFactory applications. |

The distinction is based on the purpose of a component, not its physical location or deployment mechanism. For example, an Administrator may run Kafka on infrastructure that also hosts OpenFactory services. Kafka remains an infrastructure service, while the OpenFactory processing topology deployed into ksqlDB remains part of the factory description.

Similarly, the Manager may create a virtual Docker network within the constraints established by the Administrator. This does not transfer responsibility for the underlying network infrastructure to the Manager.

Infrastructure operations may require an approval process or be performed by the Administrator on behalf of the Manager. The agreed organization determines how these operations are carried out without changing the ownership of the factory description.

```{admonition} Infrastructure ready does not mean factory deployed
:class: note

{fas}`server` An operational Docker environment, Kafka cluster and ksqlDB engine do not constitute a deployed OpenFactory system. The Manager still needs to configure and deploy the OpenFactory runtime and the components of the factory.
```

## Working with the Manager

Before preparing a deployment environment, the Administrator and Manager establish the needs of the intended factory. Relevant information includes:

- The planned OpenFactory release and deployment environment.
- The equipment, applications and external systems that need to communicate.
- The expected workload, availability and data retention requirements.
- The factory's routing, monitoring, storage and access requirements.

The Administrator provides the infrastructure endpoints, access permissions and operational constraints needed by the Manager. Changes that affect these conditions, such as infrastructure upgrades or connectivity changes, require coordination with the Manager.

Infrastructure health and factory functionality are distinct but related concerns. An infrastructure service may be operational while an OpenFactory application is incorrectly configured. Conversely, a correctly configured application may be unable to operate because an infrastructure service is unavailable. Diagnosing problems may therefore require collaboration between the two roles.

## One person, different responsibilities

An Administrator and a Manager need not be different people. In a laboratory or a small factory, one person may fulfill both roles.

Maintaining the distinction remains useful: the infrastructure configuration describes the environment in which the factory runs, while the factory repository describes the OpenFactory system deployed on it. These descriptions can evolve according to different needs and release schedules.

The Manager's part of this work is described in {doc}`/guide/managing`. The following section examines the infrastructure architecture on which these responsibilities are based.
