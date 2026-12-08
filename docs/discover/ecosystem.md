# Exploring the OpenFactory ecosystem

OpenFactory is not a single application. It is an ecosystem of related software components, development tools, example applications and simulated devices.

The projects are maintained in the [OpenFactory GitHub organization](https://github.com/openfactoryio). Each repository serves a different purpose, and you do not need to install or understand all of them to use OpenFactory.

## The main components

| Project | What it provides | Who will typically use it? |
| --- | --- | --- |
| [OpenFactory Core](https://github.com/openfactoryio/openfactory-core) | The asset model, deployment tools, configuration schemas and application framework. | All three roles |
| [OpenFactory Connectors](https://github.com/openfactoryio/openfactory-connectors) | Protocol-specific connector services for integrating industrial devices, including OPC UA and SHDR. | Administrator, Manager |
| [OpenFactory Apps](https://github.com/openfactoryio/openfactory-apps) | A collection of applications for monitoring, visualization and other factory capabilities. | Manager, Application Developer |
| [OpenFactory Virtual Assets](https://github.com/openfactoryio/openfactory-virtual-assets) | Simulated devices, such as temperature sensors, controllers and barcode readers, for testing and demonstrations. | Manager, Application Developer |
| [OpenFactory SDK](https://github.com/openfactoryio/openfactory-sdk) | Tools and Dev Container features for developing and testing against a local OpenFactory environment. | Application Developer |
| [OpenFactory Asset API](https://github.com/openfactoryio/openfactory-asset-api) | A serving-layer project providing interfaces for querying and streaming asset data. Check its repository for its current maturity. | Application Developer, Administrator |
| [OpenFactory Demo](https://github.com/openfactoryio/openfactory-demo) | An example single-node factory and supporting infrastructure configuration. | All three roles |
| [OpenFactory Test](https://github.com/openfactoryio/openfactory-test) | Integration and release-verification examples for the platform. | Platform contributors, Application Developer |

The Core also contains MTConnect integration components. Refer to the individual connector and Core repositories for the protocols and capabilities supported by a specific release.

## How the components fit together

An Administrator uses the Core and supporting infrastructure to provide an OpenFactory environment. A Manager uses the deployment tools to integrate devices through connectors and deploy applications. An Application Developer uses the SDK, Core application framework and virtual assets to develop new capabilities.

The Demo repository brings several of these elements together in a small factory. The Test repository helps verify that platform components work together.

## Where should I begin?

````{grid} 1 1 1 1
:gutter: 2

~~~{grid-item-card} {fas}`compass` I want to understand or try OpenFactory

Explore the [Demo repository](https://github.com/openfactoryio/openfactory-demo) and the [OpenFactory architecture](../architecture.rst). A small virtual factory is a useful way to see how the pieces work together without connecting production equipment.
~~~

~~~{grid-item-card} {fas}`server` I want to provide an OpenFactory platform

Start with [Core](https://github.com/openfactoryio/openfactory-core), the [Demo deployment example](https://github.com/openfactoryio/openfactory-demo) and the [Architectural Responsibility Model](../architecture/ofa_responsability_boundaries.md). These help distinguish the services OpenFactory deploys from the infrastructure that must be provided separately.

The demo is a starting point for exploration, not a production deployment blueprint.
~~~

~~~{grid-item-card} {fas}`industry` I want to manage assets and deploy applications

Explore the [User Guide](../guide.rst), the [Connectors](https://github.com/openfactoryio/openfactory-connectors), [Virtual Assets](https://github.com/openfactoryio/openfactory-virtual-assets) and [Apps](https://github.com/openfactoryio/openfactory-apps) repositories. The User Guide already describes application definitions and networking.
~~~

~~~{grid-item-card} {fas}`code` I want to develop an application

Start with the [SDK](https://github.com/openfactoryio/openfactory-sdk) and the [Application Framework reference](../api/apps/index.rst). Use virtual assets and existing application examples to familiarize yourself with how applications interact with OpenFactory.
~~~
````

## One factory, one OpenFactory version

{fas}`tags` **Use the same OpenFactory release for all versioned OpenFactory platform components.**

When developing applications for an existing factory, use the SDK version matching the OpenFactory version deployed in that factory.

Backward compatibility between OpenFactory releases is not currently guaranteed. Test upgrades before applying them to a production environment.

Third-party applications and external infrastructure dependencies can have their own version numbers; the rule above applies to the synchronized OpenFactory components.

Consult the license of each component before using it, particularly for commercial projects.

---

You now have a conceptual picture of OpenFactory, its capabilities, the people who work with it and the components that support them. The next step is to experience a running OpenFactory environment, or to explore the documentation and repositories relevant to your role.
