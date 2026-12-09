# 1.3. OpenFactory Core

[OpenFactory Core](https://github.com/openfactoryio/openfactory-core) provides the software foundation of OpenFactory. It defines the common asset model, the configuration mechanisms and the tools used to deploy and manage a factory. It also provides the framework on which OpenFactory applications are developed.

From the Manager's perspective, Core is primarily the set of tools and definitions needed to turn a factory description into a running OpenFactory system.

## What Core provides

| Component | Purpose |
| --- | --- |
| OpenFactory CLI (`ofa`) | Provides commands to configure, deploy, inspect and manage an OpenFactory system. |
| Deployment mechanisms | Translate declarative device and application definitions into deployments on the target infrastructure. |
| Configuration schemas | Define and validate the structure of factory configuration files. |
| Asset model | Provides a common representation of physical and logical assets, their attributes and methods. |
| Stream processing definitions | Define the OpenFactory processing topology to be deployed in ksqlDB. |
| Application framework | Provides the programmatic interfaces used by Application Developers to build OpenFactory applications. |

The Core repository also contains the implementation of OpenFactory runtime services, such as the Asset Forwarder and Asset Router. These services are distributed as container images and are deployed separately. Their responsibilities are introduced in the next section.

## The OpenFactory command-line interface

The OpenFactory CLI is the Manager's main interface for deployment and management operations. Installing the OpenFactory Python package provides the `ofa` command.

As described in {doc}`deployment_environment`, the CLI is used on the designated manager node of the OpenFactory cluster. It reads the factory configuration files and communicates with the deployment infrastructure and OpenFactory services to perform the requested operations.

The following table illustrates some of its capabilities.

| Command | Purpose |
| --- | --- |
| `ofa version` | Display the installed OpenFactory version. |
| `ofa config ls` | Display the OpenFactory configuration. |
| `ofa templates` | Access OpenFactory configuration templates. |
| `ofa setup-kafka` | Initialize the OpenFactory stream processing topology in ksqlDB. |
| `ofa device` | Deploy, remove and list devices. |
| `ofa apps` | Deploy, remove and list applications. |
| `ofa asset` | Register, list, inspect and manage assets. |

These command groups and examples are introduced here to illustrate the scope of the CLI. The configuration and practical use of the commands are covered in the following chapters.

## From configuration to deployment

The Manager describes the desired devices and applications through YAML configuration files. Core provides the mechanisms to validate these definitions and perform the corresponding deployment operations.

```{mermaid}
flowchart TB
    subgraph ManagerNode[Designated Swarm manager node]
        direction TB
        Definitions["Factory definitions<br/>YAML"]
        CLI["OpenFactory CLI<br/>ofa"]
        Core["OpenFactory Core<br/>Validation and deployment mechanisms"]
        Definitions --> CLI
        CLI --> Core
    end
    Infrastructure["Docker Swarm<br/>Container orchestration"]
    Services["Deployed services<br/>Running across the cluster"]
    Core -->|Deployment requests| Infrastructure
    Infrastructure -->|Schedules and runs| Services
```

The diagram illustrates the deployment process, not the exchange of data between running services. The Manager works with the factory definitions and the CLI. Core translates the deployment definitions into operations on the underlying infrastructure, while Docker Swarm schedules and runs the services.

```{admonition} Installing Core is not deploying a factory
:class: note

{fas}`layer-group` Installing OpenFactory Core makes its management tools and software interfaces available. The required infrastructure must already exist, and the OpenFactory processing topology, runtime services, connectors and applications must be configured and deployed separately according to the needs of the factory.
```

## Core in the SDK environment

In {doc}`/discover/hello_world`, the SDK installed the corresponding version of OpenFactory Core inside the Dev Container. The `ofa` commands used to deploy and inspect the virtual machine were provided by Core.

The same CLI and configuration mechanisms are used when managing an actual factory. The difference is the deployment environment and its configuration, not the fundamental management tools.

The next section introduces the OpenFactory runtime components that need to be deployed to provide the capabilities of the framework.
