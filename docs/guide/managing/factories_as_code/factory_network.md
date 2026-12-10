# 2.4. Preparing the factory network

OpenFactory components run as Docker services or containers. To communicate with each other, they need to be connected to appropriate virtual Docker networks.

The Administrator provides the operational Docker infrastructure and the underlying network connectivity. The Manager creates the virtual Docker networks required by the factory.

## The default factory network

OpenFactory uses a virtual Docker network named `factory-net` by default. This network provides a common communication environment for the OpenFactory runtime components and the connectors and applications that use it.

In a Docker Swarm deployment, the network extends across the cluster, allowing services running on different nodes to communicate. In a standalone Docker deployment, the network connects containers running on the same host.

Additional networks may be created according to the needs of the factory. At this stage, only the default factory network is prepared.

## Creating the factory network

Execute the following commands in the working environment established in {doc}`working_environment`.

First, check whether the network already exists:

```bash
docker network ls
```

If `factory-net` already exists, verify its configuration as described below. Otherwise, create the network using the appropriate command for the deployment platform.

`````{tab-set}
:sync-group: deployment-platform

````{tab-item} Docker Swarm
:sync: swarm

Create an overlay network on the designated Swarm manager node:

```bash
docker network create --driver overlay --attachable factory-net
```

The `overlay` driver allows services running on different Swarm nodes to communicate. The `--attachable` option also allows individual Docker containers to join the network when needed.

The same command applies to a single-node Swarm and a multi-node Swarm cluster. The network does not need to be created separately on each node.
````

````{tab-item} Standalone Docker
:sync: docker

Create a bridge network on the Docker host:

```bash
docker network create --driver bridge factory-net
```

The `bridge` driver allows containers on the same Docker host to communicate through the network.
````

`````

## Verifying the network

Inspect the network configuration:

```bash
docker network inspect factory-net
```

Check that the network name and driver correspond to the intended configuration:

| Deployment platform | Driver | Scope |
| --- | --- | --- |
| Docker Swarm | `overlay` | `swarm` |
| Standalone Docker | `bridge` | `local` |

For the Swarm network created above, the `Attachable` property is also set to `true`.

If an existing network does not match the intended configuration, review it before proceeding. Do not remove or recreate a network that is in use by running services.

```{note}
Creating the factory network does not connect existing infrastructure services to it. Where an infrastructure service needs to communicate through this network, coordinate its connectivity with the Administrator. Any network addressing requirements must also be respected.
```

## The factory network in the SDK sandbox

In the OpenFactory SDK sandbox, the default factory network is created automatically when the local infrastructure is started with `spinup`. No separate network creation is required.

The next section introduces the configuration of OpenFactory for the prepared deployment environment.
