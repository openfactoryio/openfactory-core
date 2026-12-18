# 2.8. Preparing the Manager's working environment

The Manager maintains the factory configuration and executes OpenFactory deployment commands in a designated working environment. In the reference organization used by this guide, this is the target Docker host for standalone Docker or a designated Swarm manager node for Docker Swarm.

## Providing the environment

Provide an authorized user account and an appropriate connection method, typically SSH for a remote environment. The account must have the agreed access to the target Docker engine.

The environment should provide:

- A supported Python version, including `pip` and support for virtual environments if used.
- Git for access to the OpenFactory Core repository and the factory repository.
- The Docker command-line tools required for the deployment procedures.
- Sufficient workspace for maintaining the factory configuration and installing the OpenFactory deployment tool.
- Connectivity to the required package repositories, source repositories and infrastructure endpoints.

The standard OpenFactory configuration uses the local Docker daemon through its Unix socket. If a different Docker connection arrangement is selected, communicate it to the Manager and verify its compatibility with OpenFactory.

Where internet or repository access is restricted, agree on a supported means of making the required software and images available. The intended versions of the deployment tool and container images must be obtainable.

## Readiness and handover

Verify that the designated account can access the environment, use the required tools and connect to the intended Docker management interface. For Swarm, verify that the interface provides the required cluster management operations.

Provide the Manager with the designated host, account and connection information, the available software environment and the relevant access restrictions.

Installing OpenFactory Core, maintaining the factory repository and configuring the deployment tool are part of the Manager's work. The corresponding procedure, with the checks performed by the Manager, is described in {doc}`/guide/managing/factories_as_code/working_environment`.
