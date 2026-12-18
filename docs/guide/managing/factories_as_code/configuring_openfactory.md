# 2.5. Configuring OpenFactory

Once the OpenFactory deployment tool is available and the factory network has been prepared, OpenFactory needs to be configured to use the infrastructure on which the factory will be deployed.

The configuration identifies the deployment platform, the streaming infrastructure and the other services used by OpenFactory. It also identifies the Unified Namespace schema of the factory.

The infrastructure and the information required to access it are provided by the Administrator, as described in {doc}`../framework/deployment_environment`.

## How OpenFactory is configured

OpenFactory provides a default configuration file, [`openfactory.yml`](https://github.com/openfactoryio/openfactory-core/blob/v0.6.8/openfactory/config/openfactory.yml), as part of the OpenFactory Core package.

Some configuration settings can be customized through environment variables. This allows the OpenFactory configuration to be adapted to a particular factory without modifying the installed OpenFactory package.

When an `ofa` command is executed, OpenFactory reads environment variables from a file named `.ofaenv` in the current working directory, in addition to those already available in the execution environment. Values already defined in the environment take precedence over values in `.ofaenv`.

The `.ofaenv` file belongs to the factory project and is maintained in the common factory repository alongside the other factory definitions, following the management organization introduced in {doc}`management_organization`.

```{mermaid}
flowchart LR
    File["Factory configuration<br/>.ofaenv"] --> Env["Environment<br/>variables"]
    Shell["Existing shell<br/>environment"] --> Env
    Env --> Config["OpenFactory<br/>configuration"]
    Defaults["Default configuration<br/>openfactory.yml"] --> Config
    Config --> CLI["ofa"]
```

## Preparing the factory project

As described in {doc}`management_organization`, the factory definitions are maintained in a common version-controlled repository.

If the factory repository already exists, obtain a working copy of this repository on the host prepared in {doc}`working_environment`, or enter the existing working copy.

When establishing a new factory project, create its initial project directory and initialize a local Git repository. For example:

```bash
mkdir -p my-factory-project
cd my-factory-project
git init -b main
```

Create a `.gitignore` file if it does not already exist, and list local files that do not belong in the common factory description.

Create a file named `.ofaenv` in the project directory if it does not already exist. The following examples illustrate the initial configuration of a factory.

The configuration is maintained as part of the common factory description. Subsequent changes to the configuration follow the same management workflow as changes to the other factory definitions.

Sensitive information, such as passwords and access credentials, must not be committed to the repository.

## Selecting the deployment platform

The `DEPLOYMENT_PLATFORM` environment variable selects the mechanism used by OpenFactory to deploy services.

`````{tab-set}
:sync-group: deployment-platform

````{tab-item} Docker Swarm
:sync: swarm

Add the following setting to `.ofaenv`:

```bash
DEPLOYMENT_PLATFORM=swarm
```

Docker Swarm is the default deployment platform. The same setting applies to a single-node Swarm and a multi-node Swarm cluster.
````

````{tab-item} Standalone Docker
:sync: docker

Add the following setting to `.ofaenv`:

```bash
DEPLOYMENT_PLATFORM=docker
```

OpenFactory deploys containers on the local Docker engine rather than Swarm services.
````

`````

Both configurations use the local Docker socket by default (`unix:///var/run/docker.sock`), in accordance with the working environment established in {doc}`working_environment`.

## Configuring the infrastructure endpoints

Add the infrastructure endpoints and factory-specific settings to `.ofaenv`. The following values are illustrative and must be adapted to the actual deployment:

```bash
# Streaming infrastructure
KAFKA_BROKER=kafka.example.com:9092
KSQLDB_URL=http://ksqldb.example.com:8088

# Asset fan-out layer
ASSET_ROUTER_URL=http://192.168.1.10:8002

# Application routing
OPENFACTORY_BASE_DOMAIN=factory.example.com

# Unified Namespace
OPENFACTORY_UNS_SCHEMA=my-factory/uns.yml
```

| Setting | Purpose |
| --- | --- |
| `KAFKA_BROKER` | Kafka bootstrap broker addresses, including ports. Multiple addresses can be specified as a comma-separated list. |
| `KSQLDB_URL` | URL of the ksqlDB server used by OpenFactory. |
| `ASSET_ROUTER_URL` | URL at which the OpenFactory Asset Router will be accessible. |
| `OPENFACTORY_BASE_DOMAIN` | Base domain used for application routing. |
| `OPENFACTORY_UNS_SCHEMA` | Path to the YAML file defining the factory's Unified Namespace schema. |

The Kafka and ksqlDB endpoints are obtained from the Administrator. The application base domain is selected in accordance with the available routing infrastructure.

The example assumes a UNS schema file named `my-factory/uns.yml`, relative to the root of the factory project. The `my-factory/` directory contains the logical description of the factory. The directory and schema file are created in {doc}`unified_namespace`. The schema must be available before deploying OpenFactory applications and devices.

### Configuring the Asset Router URL

Unlike Kafka and ksqlDB, the Asset Router is an OpenFactory runtime component deployed by the Manager.

The OpenFactory deployment tool runs on the host, outside the virtual Docker network (`factory-net`). It therefore needs an address through which it can access the Asset Router from outside this network.

The Asset Router is normally deployed with its port `8002` published on the host or Swarm cluster.

To configure `ASSET_ROUTER_URL`, use:

- In a Docker Swarm deployment, the IP address or hostname of the designated Swarm manager node.
- In a standalone Docker deployment, the IP address or hostname of the Docker host.

For example, if the host IP address is `192.168.1.10`:

```bash
ASSET_ROUTER_URL=http://192.168.1.10:8002
```

The configured address must be reachable both from the host and from the OpenFactory applications running within the Docker network. Do not use `localhost` or an internal container IP address for this shared configuration.

The Asset Router does not need to be running yet. It will become accessible at the configured address once deployed with the corresponding port configuration.

## Default and component-specific settings

The default OpenFactory configuration uses the Docker network named `factory-net`, introduced in {doc}`factory_network`. This name is defined in the installed `openfactory.yml` file, rather than through an environment variable in the current release.

The `OPENFACTORY_VERSION` setting is determined automatically by OpenFactory. Do not set it manually in `.ofaenv`.

The settings above establish the initial configuration of OpenFactory itself. Individual runtime components, connectors and applications may require additional configuration, such as NATS endpoints. These settings are introduced with the components that use them.

```{note}
The `.ofaenv` file is read by OpenFactory. Its contents are not automatically exported to the parent shell and are not necessarily available to other command-line tools.
```

## Checking the configuration

With the virtual environment activated and the current working directory set to the factory project, display the effective OpenFactory configuration:

```bash
ofa config ls
```

Check the deployment platform, the Kafka and ksqlDB endpoints, the Asset Router URL, the application base domain and the UNS schema path against the intended configuration.

If a setting differs from the corresponding value in `.ofaenv`, check whether that environment variable has already been defined in the shell.

The command displays the resolved OpenFactory configuration, including its default settings. It does not establish that the configured services are reachable or that the UNS schema exists. These checks are part of preparing and verifying the deployment.

## Configuration in the SDK sandbox

The OpenFactory SDK already configures the deployment platform and the endpoints of its local infrastructure through environment variables. As in {doc}`/discover/hello_world`, the UNS schema path is supplied for the particular project.

When experimenting in the SDK sandbox, retain the infrastructure settings supplied by the SDK. A configuration intended for an operational factory should not be used to redirect the sandbox to that factory's infrastructure.

The next section introduces the definition of the Unified Namespace, which provides the basis for organizing the factory project and its configuration files.
