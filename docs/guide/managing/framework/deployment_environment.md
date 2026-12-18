# 1.2. The deployment environment

OpenFactory runs on infrastructure provided and maintained by the Administrator. Before deploying a factory, the Manager needs to understand the capabilities of this infrastructure and how to access them.

The deployment environment is independent of the factory description. The same OpenFactory concepts and configuration mechanisms apply to a local development environment and a distributed factory, although their infrastructure configuration and operational requirements differ.

## Infrastructure provided by the Administrator

The following table summarizes the infrastructure services used by OpenFactory and the responsibilities of the Manager when using them.

| Infrastructure | What the Administrator provides | How the Manager uses it |
| --- | --- | --- |
| Docker / Docker Swarm | Operational container runtime or Swarm cluster | Deploy and configure OpenFactory services, connectors and applications. |
| Kafka | Operational Kafka cluster | Define the topics required by OpenFactory and configure its use of the streaming backbone. |
| ksqlDB | Operational stream processing engine | Deploy the OpenFactory stream processing topology. |
| NATS | Messaging infrastructure for the fan-out layer | Configure the OpenFactory components that distribute and serve asset data. |
| Traefik | HTTP reverse proxy and associated network and DNS configuration | Define the exposure of OpenFactory applications. |
| Prometheus | Metrics collection infrastructure | Configure factory-specific monitoring and deploy the Metrics Registry where required. |
| Networking | Underlying network infrastructure and connectivity | Create and configure the virtual Docker networks required by the factory. |
| Storage | Storage services, where required | Configure persistent storage for applications. |

The supporting infrastructure services required depend on the capabilities of the factory. Their use by OpenFactory is described in the following sections.

```{admonition} Infrastructure and factory responsibilities
:class: note

{fas}`server` The Administrator provides the infrastructure. The Manager defines and deploys the OpenFactory system on that infrastructure. An operational Kafka cluster, for example, does not imply that the OpenFactory topics and stream processing topology have already been configured.
```

The architectural reasons for this separation are described in the {doc}`/architecture/ofa_responsability_boundaries`.

## Information required for deployment

In addition to operational infrastructure, the Administrator provides the information and access permissions necessary to use it. Depending on the deployment, this includes:

| Information | Purpose |
| --- | --- |
| Designated Swarm manager node and authorized SSH access | Connect to the working environment from which OpenFactory services are deployed and managed. |
| Network requirements and constraints | Create the virtual Docker networks and establish the required connectivity in accordance with the provided infrastructure. |
| Kafka broker addresses | Access the streaming backbone. |
| ksqlDB endpoint | Deploy and access the stream processing topology. |
| NATS endpoints | Configure the asset fan-out layer. |
| Application base domain and routing infrastructure | Configure application exposure and identify the resulting URLs. |
| Monitoring endpoints and access | Integrate and observe factory monitoring. |
| Available storage services | Configure storage for applications that require it. |
| Deployment resources and constraints | Select suitable placement and resource requirements for deployed services. |

The necessary connectivity to industrial equipment, infrastructure services and container image registries must also be available. Access to the target environment must be authorized for the deployment and management operations to be performed.

This information is used to configure OpenFactory. The configuration mechanisms are introduced in the next chapter, Factories as Code.

## The Manager's working environment

When managing an actual factory, the Manager works remotely on a designated manager node of the OpenFactory cluster.

A connection to this node is established from a personal workstation, typically using SSH or a remote development environment such as [Visual Studio Code Remote SSH](https://code.visualstudio.com/docs/remote/ssh).

The OpenFactory command-line interface (`ofa`) is installed on the manager node, where the working copy of the factory repository is also maintained. Factory configuration files are edited remotely, and deployment commands are executed on this node, not on the personal workstation.

```{mermaid}
flowchart TB

    Workstation("<b>Manager's workstation</b><br/>VS Code / SSH client")

    subgraph Cluster["OpenFactory cluster"]
        direction TB

        subgraph ManagerNode["Swarm manager node"]
            direction LR
            Repo("Factory repository<br/>YAML · Git")
            CLI("OpenFactory CLI<br/>ofa")

            Repo ~~~ CLI
        end

        A("Node A<br/>Running services")
        B("Node B<br/>Running services")
        C("Node C<br/>Running services")

        ManagerNode --> A
        ManagerNode -->|Service deployment| B
        ManagerNode --> C
    end

    Workstation -->|Remote connection SSH| ManagerNode

    classDef workstation fill:#eef0f2,stroke:#64748b,color:#111827
    classDef service fill:#e6ebf7,stroke:#6488bf,color:#111827

    class Workstation workstation
    class Repo,CLI,A,B,C service

    style Cluster fill:#f6f8fc,stroke:#6488bf,stroke-dasharray:5 3,color:#111827
    style ManagerNode fill:#e6ebf7,stroke:#6488bf,color:#111827
```

Docker Swarm distributes the deployed services across the cluster according to the deployment definitions and available resources. No individual connection to the other cluster nodes is required to deploy OpenFactory services.

The personal workstation therefore serves as the interface to the remote working environment rather than as the execution environment for OpenFactory deployment tools.

The Administrator provides access to the designated manager node, together with the necessary permissions to deploy and manage services.

```{note}
A Docker Swarm manager node is a technical role within the Swarm cluster. It should not be confused with the OpenFactory Manager, which describes a human responsibility.
```

## Learning with the OpenFactory SDK

The [OpenFactory SDK](https://github.com/openfactoryio/openfactory-sdk) provides a self-contained development environment primarily intended for Application Developers. For Managers, it also provides a sandbox in which OpenFactory concepts, configurations and deployment procedures can be explored without dedicated factory infrastructure.

In {doc}`/discover/hello_world`, the SDK provided both the local infrastructure and the initial OpenFactory runtime services. The `spinup` command combined infrastructure startup and OpenFactory deployment for convenience. The working environment and deployment infrastructure were both provided locally by the SDK, so a remote connection to a cluster node was not required.

When deploying an actual factory, these responsibilities are separated. The Administrator provides the infrastructure, and the Manager configures and deploys the OpenFactory system on it.

The next section introduces OpenFactory Core, which provides the tools used to perform this work.
