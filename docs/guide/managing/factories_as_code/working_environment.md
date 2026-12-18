# 2.3. Preparing the working environment

The Manager works in an environment from which the factory configuration files can be maintained and OpenFactory deployment commands can be executed. As described in {doc}`../framework/deployment_environment`, the deployment infrastructure is provided by the Administrator.

Managing OpenFactory assets requires the OpenFactory deployment tool, provided through the OpenFactory command-line interface (`ofa`).

Preparing the working environment consists of accessing the target host, installing the deployment tool and verifying that it is available.

## Accessing the working environment

`````{tab-set}
:sync-group: deployment-platform

````{tab-item} Docker Swarm
:sync: swarm

Connect to the designated Swarm manager node using the account and connection information provided by the Administrator.

For example, from the personal workstation:

```bash
ssh openfactory@manager-node
```

Replace `openfactory` and `manager-node` with the authorized account and hostname (or IP address) of the designated node.

Alternatively, establish the connection using [Visual Studio Code Remote SSH](https://code.visualstudio.com/docs/remote/ssh). The integrated terminal and files opened through the remote connection are on the manager node.

Execute the remaining commands on the manager node. Docker Swarm distributes deployed services across the cluster; no separate connection to each worker node is required.
````

````{tab-item} Standalone Docker
:sync: docker

Work on the host running the Docker engine on which OpenFactory services will be deployed. This may be the local computer or a remote host provided by the Administrator.

For a remote host, establish an SSH connection or use Visual Studio Code Remote SSH as appropriate. Execute the remaining commands on the Docker host.
````

`````

## Checking the prerequisites

The working environment needs:

- Access to the target Docker engine with the permissions required to deploy and manage services.
- Python, including `pip` and support for creating virtual environments if one is used, for the current installation procedure of the deployment tool.
- Git, to install the deployment tool from the OpenFactory Core repository and maintain the factory project.
- Access to the package repositories and container image registries required by the deployment.

For OpenFactory 0.6.8, the Core unit test workflow includes Python 3.12, 3.13 and 3.14. The following commands assume that `python3` refers to one of these Python versions.

Check that Python and Git are available:

```bash
python3 --version
git --version
```

Check access to the Docker engine:

`````{tab-set}
:sync-group: deployment-platform

````{tab-item} Docker Swarm
:sync: swarm

```bash
docker info
docker node ls
```

The node list confirms that the working environment has access to the Swarm management interface. A single-node Swarm deployment uses the same commands.
````

````{tab-item} Standalone Docker
:sync: docker

```bash
docker info
docker ps
```

The commands should complete without a connection or permission error. Swarm membership is not required.
````

`````

The commands assume access to the local Docker engine, corresponding to the default Docker connection used by OpenFactory (`unix:///var/run/docker.sock`). If Docker is configured to use another endpoint or context, check the connection details with the Administrator.

Infrastructure installation, Swarm initialization and changes to access permissions remain the responsibility of the Administrator.

## Installing the OpenFactory deployment tool

The OpenFactory deployment tool (`ofa`) is currently distributed as part of the [OpenFactory Core](https://github.com/openfactoryio/openfactory-core) Python package. Installing the corresponding release of Core makes the deployment tool available.

Select the OpenFactory release intended for the factory, following the version management principles described in {doc}`../framework/openfactory_versions`.

A Python virtual environment is a convenient way to isolate the OpenFactory installation from other Python packages on the host. The following example creates a virtual environment for release 0.6.8 in the Manager's home directory. The location is a working convention, not an OpenFactory requirement.

Create the virtual environment:

```bash
python3 -m venv ~/.venvs/openfactory-0.6.8
```

Activate the virtual environment before installing the deployment tool:

```bash
source ~/.venvs/openfactory-0.6.8/bin/activate
```

Activation makes the Python interpreter and installed commands of the virtual environment available in the current shell.

Install the corresponding release of OpenFactory Core directly from its Git repository:

```bash
python -m pip install "git+https://github.com/openfactoryio/openfactory-core.git@v0.6.8"
```

Replace the release tag and virtual environment name when installing another release.

```{note}
The virtual environment needs to be created only once. In each new shell session, activate it before running any `ofa` commands:

~~~bash
source ~/.venvs/openfactory-0.6.8/bin/activate
~~~

The activation applies only to the current shell session. There is no need to reinstall the deployment tool each time.
```

This installation procedure is common to Docker Swarm and standalone Docker. The deployment platform and infrastructure connection settings are configured in the following section.

## Checking the installation

Check that the OpenFactory command-line tool is available:

```bash
ofa version
```

For the release installed in the example, the reported version is:

```text
0.6.8
```

Display the available command groups:

```bash
ofa --help
```

These commands also initialize Docker access. With the default Swarm configuration, a standalone Docker host may produce a warning that it is not a Swarm manager until the deployment platform is configured. Resolve unexpected connection or permission errors before proceeding.

```{note}
Installing the OpenFactory deployment tool does not initialize the streaming topology or deploy the runtime services. A successful version check does not establish that the factory is operational.
```

## Working with the OpenFactory SDK

The OpenFactory SDK provides a self-contained development environment primarily intended for Application Developers. From the Manager's perspective, it provides a sandbox in which OpenFactory configurations, deployment procedures and individual capabilities can be explored and tested without having to establish an operational factory deployment.

In an SDK environment, such as the Dev Container introduced in {doc}`/discover/hello_world`, the corresponding version of the OpenFactory deployment tool is already available, and the local Docker deployment environment is configured by the SDK. No separate installation of the deployment tool is required.

Although the SDK is not intended as the operational environment of a factory, the same `ofa` commands and configuration mechanisms are used in both environments. This allows the Manager to become familiar with the tools and experiment with factory configurations in a self-contained environment.

With the working environment prepared, the next step is to establish the virtual Docker network used by the factory's deployed components.
