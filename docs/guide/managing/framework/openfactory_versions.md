# 1.8. OpenFactory versions

An OpenFactory system consists of several software components that work together. The installed version of OpenFactory Core, the runtime services and the connectors must therefore be considered together when defining and maintaining a factory.

Version selection is part of the factory description, rather than an incidental property of the deployment environment.

## One factory, one OpenFactory version

The versioned OpenFactory platform components are released in coordination with one another. A factory should use a consistent OpenFactory release across these components.

```{admonition} One factory, one OpenFactory version
:class: note

{fas}`tags` Use the same OpenFactory release for all synchronized OpenFactory platform components. Backward compatibility between different OpenFactory releases is not currently guaranteed.
```

For example, for a factory targeting OpenFactory v0.6.8:

| Component | Corresponding version |
| --- | --- |
| OpenFactory Core and CLI | 0.6.8 |
| OpenFactory processing topology | Provided by Core 0.6.8 |
| Asset Router | v0.6.8 |
| Asset Forwarder | v0.6.8 |
| Metrics Registry | v0.6.8 |
| OpenFactory Connectors | v0.6.8 |
| Applications released as part of the synchronized OpenFactory release | v0.6.8 |
| OpenFactory SDK infrastructure feature for local development and testing | 0.6.8 |

The `v` prefix used in release and container image tags does not indicate a different version from the corresponding Python package version.

The SDK is not a service that needs to be deployed in the actual factory. Its version is relevant when preparing a local environment to develop or test against a particular OpenFactory release.

## Components with independent versions

The version consistency rule does not mean that every software component used in a factory must have the same version number.

| Category | Version selection |
| --- | --- |
| External infrastructure (Docker, Kafka, ksqlDB, NATS, Traefik and Prometheus) | Versions are selected and maintained by the Administrator, taking OpenFactory infrastructure requirements into account. |
| Synchronized OpenFactory components | Use the release selected for the factory. |
| Factory-specific and third-party applications or adapters | Maintain their own versions and establish compatibility with the selected OpenFactory release. |

An application developed specifically for a factory may, for example, have version `v1.2.0` while the factory runs OpenFactory v0.6.8. Its version identifies the application release, not the OpenFactory release with which it is compatible.

The Application Developer establishes and documents this compatibility. The Manager selects an appropriate application release for the factory.

## Version selection and factory definitions

A factory description should identify the OpenFactory release and the software versions required to reproduce its deployment.

Container images can be referenced by versioned tags in the deployment definitions. For example, an Asset Router image for the release used above is:

```text
ghcr.io/openfactoryio/asset-router:v0.6.8
```

Environment variable substitution can be used to centralize version selection rather than repeating the same release tag throughout the factory definitions. This approach was introduced in {doc}`/discover/hello_world`.

The selected release and the actual versions of the deployed components must remain consistent. Mutable image tags such as `latest` are not a reliable way to identify a reproducible factory configuration.

Configuration mechanisms and version-controlled factory definitions are covered in Chapter 2, Factories as Code.

## Preparing an OpenFactory upgrade

Changing the OpenFactory release is a change to the factory as a whole, rather than an isolated update to one container image.

Before applying an upgrade to an operational factory:

1. Review the release information and any changes to configuration schemas, processing definitions or infrastructure requirements.
2. Identify the synchronized components that must be upgraded and verify compatibility with independently versioned applications and adapters.
3. Coordinate any required infrastructure changes with the Administrator.
4. Test the proposed configuration and deployment in an appropriate non-production environment, including the behavior of existing assets and applications.
5. Plan the deployment sequence, data protection and recovery procedures before applying the change to the operational factory.

An SDK environment matching the target OpenFactory release can be useful for initial compatibility tests. Testing on representative infrastructure is also important when the upgrade affects distributed deployment, persistent data or production operating conditions.

Version management and factory upgrade procedures are discussed further in the operational management part of this guide.

## From understanding to deployment

This chapter introduced the OpenFactory framework, the infrastructure provided by the Administrator, the tools available to the Manager and the components that constitute an operational factory.

The next chapter puts these concepts into practice by introducing the configuration and deployment of OpenFactory following the Factories as Code approach.

Further information about the software projects and their releases is available in {doc}`/discover/ecosystem` and the [OpenFactory GitHub organization](https://github.com/openfactoryio).
