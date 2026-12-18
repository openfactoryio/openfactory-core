# 2.1. The factory as a software project

OpenFactory applies established software engineering practices to the deployment and management of industrial systems.

Rather than configuring a factory exclusively through graphical interfaces, individual tools and manual procedures, the Manager describes its digital system through configuration files.

These files define how OpenFactory uses the available infrastructure, how physical equipment is integrated, how assets are organized and which applications are deployed.

## The factory description

```{admonition} Factories as Code
:class: note

{fas}`code-branch` The configuration files of a factory constitute an explicit description of its digital system.
```

A factory description typically includes:

- OpenFactory configuration.
- The Unified Namespace schema.
- Deployment definitions for OpenFactory runtime components.
- Connector configurations.
- Device definitions.
- Application definitions.

These definitions are maintained as part of a factory project. Together, they describe the components and configuration required to establish the OpenFactory system for a particular factory.

## The factory repository

The factory project can be maintained in a version-controlled repository using tools such as Git.

The repository belongs to the factory. It is distinct from the repositories containing the implementation of OpenFactory, its connectors and its applications.

This separation allows the Manager to concentrate on the composition and configuration of the factory without having to maintain the implementation of the individual software components.

## From description to operation

The Manager uses the OpenFactory deployment tools to bring the factory description into operation on the available infrastructure.

```{mermaid}
flowchart LR
    Repo["Factory repository<br/>Configuration files"]
    Tools["Deployment tools"]
    Factory["Running<br/>OpenFactory system"]

    Repo --> Tools --> Factory

    classDef component fill:#e6ebf7,stroke:#6488bf,color:#111827
    class Repo,Tools,Factory component
```

As the factory evolves, its configuration files are maintained to reflect the intended composition and configuration of the system.

This approach supports reproducible deployments, documentation of changes and collaboration between the people responsible for the factory.

## Starting a factory project

Throughout this chapter, we progressively establish an example factory with two production areas, machining and assembly.

We prepare the OpenFactory runtime, integrate a machine on the first machining line and deploy an application that monitors the line. The other equipment and applications illustrated in the example show how the factory description can be extended.

Unlike `/discover/hello_world`, this chapter is not a self-contained tutorial. The examples illustrate the procedures used to establish an actual factory. Infrastructure endpoints, equipment interfaces and factory-specific application configuration must be adapted to the intended deployment.

Docker Swarm is used as the reference deployment environment throughout this guide. Where configuration or deployment procedures differ for standalone Docker, the corresponding alternatives are presented separately.
