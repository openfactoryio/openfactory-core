# Hello World — A first OpenFactory system

**A first factory, built from scratch.**

This tutorial introduces the deployment of a first OpenFactory system on a local computer. A virtual production machine is deployed and operated through a web interface, and its live data is explored through OpenFactory.

No physical equipment, infrastructure expertise or application programming is required.

```{admonition} A virtual production machine
:class: note

{fas}`industry` A virtual production machine that produces parts, changes temperature, publishes live data and responds to operator commands.
```

<!-- Add an actual screenshot of the running Streamlit dashboard here after the first successful walkthrough. -->

```{mermaid}
flowchart LR
    Operator[Operator interface] <-->|Asset data and commands| OFA[OpenFactory]
    OFA <-->|Attributes and methods| Machine[Virtual production machine]
```

The machine and its web interface are provided by an existing OpenFactory application. A local environment is provided by the OpenFactory SDK. The application is deployed in this environment using a small configuration file.

## 1. Prerequisites

The following prerequisites are required:

- [Docker](https://docs.docker.com/get-started/get-docker/), installed and running.
- [Visual Studio Code](https://code.visualstudio.com/).
- The [Dev Containers extension](https://marketplace.visualstudio.com/items?itemName=ms-vscode-remote.remote-containers) for Visual Studio Code.
- An Internet connection to download the container images and software.

A local Docker environment suitable for development and testing is required. No existing OpenFactory installation is needed.

```{admonition} One version
:class: note

{fas}`tags` This walkthrough targets OpenFactory v0.6.8. The SDK and the demo application use the corresponding release.
```

Several container images are downloaded during the initial setup. Sufficient memory and free disk space must be available for Docker and the SDK services.

## 2. Creating the OpenFactory environment

1. **Create the project folder**

   Create an empty project folder named `hello-openfactory` and open it in Visual Studio Code.

2. **Define the Unified Namespace schema**

   Create a file named `uns.yml` in the project root with the following content:

   ```yaml
   namespace_structure:
     - inc: OpenFactory
     - asset: ANY
     - attribute: ANY

   uns_template: "inc/asset/attribute"
   ```

   This minimal Unified Namespace (UNS) schema organizes asset attributes under a common namespace. It is required by OpenFactory, including the supporting applications deployed by the SDK during startup.

3. **Configure the Dev Container**

   Create the `.devcontainer` subdirectory and a file named `devcontainer.json` inside it:

   ```text
   hello-openfactory/
   ├── .devcontainer/
   │   └── devcontainer.json
   └── uns.yml
   ```

   Add the following content to `devcontainer.json`:

   ```json
   {
     "name": "Hello OpenFactory",
     "image": "ghcr.io/openfactoryio/devcontainer-py3.14:v0.6.8",
     "features": {
       "ghcr.io/devcontainers/features/docker-in-docker:4.1.4": {},
       "ghcr.io/openfactoryio/openfactory-sdk/infra:0.6.8": {}
     },
     "customizations": {
       "vscode": {
         "settings": {
           "terminal.integrated.defaultProfile.linux": "bash-login",
           "terminal.integrated.profiles.linux": {
             "bash-login": {
               "path": "/bin/bash",
               "args": ["-l"]
             }
           }
         }
       }
     },
     "containerEnv": {
       "OPENFACTORY_UNS_SCHEMA": "${containerWorkspaceFolder}/uns.yml"
     },
     "forwardPorts": [80],
     "portsAttributes": {
       "80": {
         "label": "OpenFactory web applications",
         "onAutoForward": "silent"
       }
     }
   }
   ```

   This file describes the development environment. OpenFactory and its supporting services are provided by the [OpenFactory SDK](https://github.com/openfactoryio/openfactory-sdk).
   
   The [Docker-in-Docker feature](https://github.com/devcontainers/features/tree/main/src/docker-in-docker) enables application deployment from within the Dev Container.

   The forwarded port provides access to web applications from the host computer.

   The `OPENFACTORY_UNS_SCHEMA` environment variable identifies the Unified Namespace schema used by OpenFactory and points to the `uns.yml` file created earlier.

4. **Open the Dev Container**

   Open the VS Code Command Palette (`F1` or `Ctrl+Shift+P` / `Cmd+Shift+P`) and select **Dev Containers: Reopen in Container**. The development environment is then built by VS Code.

   Once the container is ready, open a new terminal in VS Code. All subsequent commands are executed inside the Dev Container unless otherwise specified.

5. **Verify the environment**

   Verify the OpenFactory installation:

   ```bash
   ofa version
   ```

   The expected version is `0.6.8`.

   ````{admonition} Expected Kafka diagnostic messages
   :class: note

   During the execution of OpenFactory CLI commands inside the SDK environment,
   messages such as the following may appear:

   ```text
   Failed to resolve 'broker:29092': No address associated with hostname
   ```

   This is expected in the SDK development environment. The hostname `broker`
   is internal to the Docker network, while the CLI can reach Kafka through
   the alternative broker address configured by the SDK.

   These messages can safely be ignored as long as the commands complete
   successfully and the deployed applications are available.
   ````

## 3. Starting OpenFactory

1. **Start the platform**

   Start the local OpenFactory platform from the Dev Container terminal:

   ```bash
   spinup
   ```

   The local OpenFactory infrastructure is started and configured by the SDK. No manual configuration of the individual services is required.

   Successful startup is indicated by the following message:

   ```text
   ✅  OpenFactory stack is ready!
   ```

2. **Verify the platform**

   Check the application management interface:

   ```bash
   ofa apps ls
   ```

   Supporting applications may already be listed, as they are deployed by the SDK.

```{admonition} Platform ready
:class: note

{fas}`server` The local OpenFactory environment is ready for application deployment.
```

## 4. Defining and deploying a first application

The [OpenFactory Streamlit Demo App](https://github.com/openfactoryio/openfactory-apps/tree/v0.6.8/apps/streamlit-app-demo) is used in this example. It simulates a production machine and provides an interactive web interface.

1. **Define the application**

   Create a file named `machine.yml` in the project root with the following content:

   ```yaml
   apps:
     machine:
       uuid: HELLO-MACHINE
       image: ghcr.io/openfactoryio/streamlit-app-demo:${OPENFACTORY_VERSION}
       routing:
         expose: true
         port: 4000
       networks:
         - factory-net
   ```

   This small configuration file describes the application to be deployed:

   | Entry | Meaning |
   | --- | --- |
   | `uuid` | Identifies the virtual machine as an asset in OpenFactory. |
   | `image` | Selects the ready-to-use application image. The `OPENFACTORY_VERSION` environment variable is set by the SDK, ensuring that the application uses the same OpenFactory release as the local environment. |
   | `routing` | Makes the application's web interface accessible through OpenFactory's routing mechanism. |
   | `networks` | Connects the application to the SDK's factory network. |

   There is no need to download or build the application source code.

   The project now has the following structure:

   ```text
   hello-openfactory/
   ├── .devcontainer/
   │   └── devcontainer.json
   ├── uns.yml
   └── machine.yml
   ```

2. **Deploy the application**

   Deploy the application:

   ```bash
   ofa apps up machine.yml
   ```

   OpenFactory reads the definition, retrieves the container image if needed, and deploys the application.

3. **Verify application availability**

   Check application availability:

   ```bash
   ofa apps ls
   ```

   The entry `HELLO-MACHINE` should be listed with the availability `AVAILABLE`. If the application is still starting, repeat the command after a short time.

```{admonition} Factories as Code
:class: note

{fas}`code-branch` An industrial application has been deployed from a configuration file. The declarative description is converted into a running service by OpenFactory.
```

## 5. Accessing the machine dashboard

OpenFactory automatically configures application routing during deployment. The web interface is accessible both from within the Dev Container and from the host computer.

1. **Check the web interface**

   The application is assigned the hostname `hello-machine.openfactory.local` in the SDK environment.

   Check the web interface from the Dev Container terminal:

   ```bash
   curl -I http://hello-machine.openfactory.local/
   ```

2. **Verify port forwarding**

   Browser access from the host computer is provided through the forwarded HTTP port in VS Code.

   Open the **Ports** view in VS Code. Container port `80` should be listed. If it is absent, select **Forward a Port** and enter `80`.

   Identify the local port in the **Forwarded Address** column. If necessary, change it to an available local port (for example, `8080`). Keep port forwarding private to the host computer.

3. **Open the dashboard**

   Open `http://localhost/hello-machine/` in a browser.

   If a different local port is forwarded, adjust the URL accordingly (for example, `http://localhost:8080/hello-machine/`).

   OpenFactory automatically provides path-based routing for applications deployed in the SDK environment. No manual DNS or routing configuration is required.

   ```{tip}
   If the dashboard does not appear, verify application availability, the forwarding of container port `80`, and the application path and local port in the browser URL.
   ```

## 6. Operating the virtual machine

{fas}`industry` The operator interface of the virtual production machine is now available.

1. **Start production**

   In the **Monitoring & Control** tab, select **Start machine**.

   Observe the increasing production count and the temperature approaching the operating setpoint.

2. **Change the operating temperature**

   Open the **Machine Settings** tab, set the operating temperature to `80 °C`, and apply the new setting.

   Return to **Monitoring & Control** and observe the temperature approaching the new setpoint.

<!-- Insert a verified screenshot of Monitoring & Control with the machine running. -->

The machine is simulated, but the application and its integration with OpenFactory are real.

## 7. Exploring the machine as an OpenFactory asset

The web dashboard is only one interface to the machine. Its data can also be accessed by other applications through OpenFactory.

1. **Inspect asset attributes**

   While the machine is running, inspect the asset from the Dev Container terminal:

   ```bash
   ofa asset inspect HELLO-MACHINE
   ```

   Attributes such as `status`, `temperature` and `counter` should be listed. Repeat the command after a few seconds to observe changes in their values.

2. **Discover asset methods**

   List the operations exposed by the asset:

   ```bash
   ofa asset methods HELLO-MACHINE
   ```

   Methods such as `start_machine`, `stop_machine` and `set_operating_temperature` should be listed. These methods can be called by other OpenFactory applications to interact with the machine programmatically.

3. **Verify a state change**

   Select **Stop machine** in the dashboard. Inspect the asset again to verify the change in state.

   ```{admonition} More than a dashboard
   :class: note

   {fas}`network-wired` The machine is an OpenFactory asset. Its data and operations are available to other applications independently of the operator interface. This is the starting point for connecting and coordinating industrial systems.
   ```

## 8. Cleanup

1. **Remove the application**

   Once the tutorial is complete, remove the application:

   ```bash
   ofa apps down machine.yml
   ```

2. **Stop the SDK environment**

   ```{warning}
   The SDK teardown removes its infrastructure volumes, including locally stored data. This command must only be used in a disposable development environment, not in a production factory.
   ```

   Stop the SDK environment:

   ```bash
   teardown
   ```

   The three configuration files can be retained. The environment can be restarted with `spinup`, and the machine can be redeployed using the same YAML file.

3. **Restore the local environment**

   Remove the hosts-file entry added for this tutorial and close the Dev Container.

## First OpenFactory system

{fas}`check-circle` A first OpenFactory system has been deployed, a virtual production machine has been operated, and its live data and methods have been explored. No physical equipment or application programming was required.

This small example uses the same asset and application concepts introduced in [Discover OpenFactory](../discover.rst). They are the basis for building much larger industrial systems.

## Where to go next

Further learning paths are organized according to the three OpenFactory roles:

~~~{card} {fas}`server` Administrator

Provisioning and operation of an OpenFactory platform outside the development environment.
~~~

~~~{card} {fas}`industry` Manager

Equipment integration, asset organization and application deployment in a factory.
~~~

~~~{card} {fas}`code` Application Developer

Application development and testing in the SDK Dev Container.
~~~

Further resources are available in the [User Guide](../guide.rst), [Architecture](../architecture.rst) and [OpenFactory ecosystem](ecosystem.md).
