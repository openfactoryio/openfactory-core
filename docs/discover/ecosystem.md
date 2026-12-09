# Exploring the OpenFactory ecosystem

OpenFactory is not a single application. It is an ecosystem of related software components, development tools, example applications and simulated devices.

The projects are maintained in the [OpenFactory GitHub organization](https://github.com/openfactoryio). Each repository serves a different purpose. Installation or knowledge of all components is not required.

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

[Hello World](hello_world.md) provides a first hands-on experience of OpenFactory, starting from an empty project. A more complete factory example is available in the [Demo repository](https://github.com/openfactoryio/openfactory-demo), and a deeper technical perspective is provided in the [OpenFactory architecture](../architecture.rst).
~~~

~~~{grid-item-card} {fas}`server` I want to provide an OpenFactory platform

Start with [Core](https://github.com/openfactoryio/openfactory-core), the [Demo deployment example](https://github.com/openfactoryio/openfactory-demo) and the [Architectural Responsibility Model](../architecture/ofa_responsability_boundaries.md). These help distinguish the services OpenFactory deploys from the infrastructure that must be provided separately.

The demo is a starting point for exploration, not a production deployment blueprint.
~~~

~~~{grid-item-card} {fas}`industry` I want to manage assets and deploy applications

Explore the [User Guide](../guide.rst), the [Connectors](https://github.com/openfactoryio/openfactory-connectors), [Virtual Assets](https://github.com/openfactoryio/openfactory-virtual-assets) and [Apps](https://github.com/openfactoryio/openfactory-apps) repositories. The User Guide already describes application definitions and networking.
~~~

~~~{grid-item-card} {fas}`code` I want to develop an application

Start with the [SDK](https://github.com/openfactoryio/openfactory-sdk) and the [Application Framework reference](../api/apps/index.rst). Virtual assets and existing application examples demonstrate how applications interact with OpenFactory.
~~~
````

## One factory, one OpenFactory version

{fas}`tags` **Use the same OpenFactory release for all versioned OpenFactory platform components.**

When developing applications for an existing factory, use the SDK version matching the OpenFactory version deployed in that factory.

Backward compatibility between OpenFactory releases is not currently guaranteed. Test upgrades before applying them to a production environment.

Third-party applications and external infrastructure dependencies can have their own version numbers; the rule above applies to the synchronized OpenFactory components.

Consult the license of each component before using it, particularly for commercial projects.

---

The preceding pages introduce OpenFactory, its capabilities, its user roles and the components that support them.

These concepts are put into practice in Hello World. A virtual production machine is deployed locally using the OpenFactory SDK, operated through a web interface, and inspected through OpenFactory. No physical equipment or application programming is required.

```{button-ref} /discover/hello_world
:ref-type: doc
:color: primary
:outline:

{fas}`rocket` Try Hello World
```
