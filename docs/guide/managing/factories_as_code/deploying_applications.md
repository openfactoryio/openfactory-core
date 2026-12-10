# 2.10. Deploying applications

Once the equipment is integrated into OpenFactory, applications can use its information to provide additional functionality to the factory. Examples include production monitoring, quality management and coordination of production operations.

From the Manager's perspective, deploying an existing application consists of selecting an application, describing how it is to be used in the factory, deploying it and verifying its operation. Developing the application itself is the responsibility of the Application Developer.

## Preparing the application

Consider the monitoring application associated with the first machining line of the example factory introduced in {doc}`unified_namespace`.

Assume that an Application Developer has provided an OpenFactory-compatible application that monitors the operational status of the machines on this line. Before deploying the application, obtain the following information from its provider:

- The container image and release to deploy, compatible with the OpenFactory release used by the factory.
- The information and services required by the application, including the asset attributes or methods it uses.
- Any application-specific configuration and deployment requirements, such as access to storage or a web interface.

The container image must be accessible from the deployment environment. For this example, assume that the application is available from a container registry and that the equipment integrated in {doc}`integrating_devices` provides the required information.

## Describing the application

Maintain the application definition alongside the device definitions of the first machining line, following the repository organization introduced in {doc}`factory_repository`.

Create `my-factory/machining/line-1/app_line-monitor.yml`:

```yaml
apps:
  line-monitor:
    uuid: MACHINING-LINE-1-MONITOR
    uns:
      area: machining
      line: line-1
      asset: line-monitor
    image: registry.example.com/factory/line-monitor:1.0.0
    networks:
      - factory-net
```

The `apps` entry contains one or more application definitions. This example illustrates the following configuration entries:

| Entry | Purpose |
| --- | --- |
| `uuid` | Identifies the application as an OpenFactory asset. |
| `uns` | Associates the application with its logical context in the factory. |
| `image` | Selects the container image and release of the application. |
| `networks` | Connects the application to the virtual Docker network prepared in {doc}`factory_network`. |

The resulting UNS identifier is `my-factory/machining/line-1/line-monitor`.

The image address is illustrative: it represents a factory-specific application rather than an existing OpenFactory image. Replace it with the actual image reference supplied by the Application Developer, and adapt the definition to the application's documented requirements. The version of a factory-specific application need not be the same as the OpenFactory release number, but the application must be compatible with that release.

An application definition may also specify environment variables, storage, web interface routing, resource requirements and other deployment settings. This short example illustrates only a small subset of the available configuration entries. For a complete description, consult {doc}`/guide/applications/definition` and the corresponding {doc}`/api/schemas/apps` reference. Application-specific settings are documented by the application provider.

## Configuring the application for the factory

The monitoring application obtains machine information through OpenFactory rather than establishing its own OPC UA connection to the equipment.

```{mermaid}
flowchart LR
    Machine[Machine] -->|OPC UA| Gateway[OPC UA gateway]
    Gateway -->|Asset events| OFA[OpenFactory]
    OFA -->|Machine information| Monitor[Line monitor]
```

The position of the monitoring application in the UNS expresses its logical context. It does not automatically configure the application to monitor the devices of that line. Configure the selection of machines and the information to be used according to the application's documentation.

For example, an application designed to identify equipment by its UNS identifier can refer to `my-factory/machining/line-1/machine-01`, independently of the communication protocol used by that machine.

The actual selection mechanism and the names of any configuration parameters depend on the application.

## Deploying the application

With the OpenFactory runtime operational, the required equipment integrated and the application definition prepared, execute the following command from the root of the factory project:

```bash
ofa apps up my-factory/machining/line-1/app_line-monitor.yml
```

OpenFactory reads the application definition, validates its configuration and UNS information, and deploys the application on the configured Docker platform. It also supplies the OpenFactory service endpoints required by the application.

The same command and application definition apply to Docker Swarm and standalone Docker for this example.

If several applications of the production line have been described, select their configuration files together by specifying the directory:

```bash
ofa apps up my-factory/machining/line-1
```

As explained in {doc}`factory_repository`, this selects application definition files matching `app_*.yml` in the directory and its subdirectories. It does not integrate the devices of the line. Ensure that the prerequisites of the selected applications are satisfied before deploying them.

## Verifying the application

Inspect the application as an OpenFactory asset:

```bash
ofa asset inspect MACHINING-LINE-1-MONITOR
```

Check that the displayed UNS identifier corresponds to the intended logical context and that the `avail` attribute indicates `AVAILABLE`. Inspect any additional attributes exposed by the application.

Availability alone does not establish that the application is performing its intended function. Verify its operation according to the application documentation. For the example monitoring application, check that it obtains the status of the intended machines and that the information it provides corresponds to their actual operating status. If the application provides a user interface, access it using its configured routing information.

If the application is unavailable or does not provide the expected functionality, check its deployment status, logs, configuration and the availability of the assets and services it requires.

```{admonition} Integrating equipment and applications
:class: note

{fas}`network-wired` Devices and applications are described using a common asset model. Applications can use the information provided by integrated equipment through OpenFactory, independently of the protocol used to communicate with that equipment.
```

## Extending the factory with applications

The same approach applies to applications operating at other levels of the factory. An area-wide production summary can be described in `my-factory/machining/app_area-summary.yml`, and a factory-wide quality application in `my-factory/app_quality-overview.yml`. These are further examples of possible application definitions, not components required by OpenFactory.

The logical organization established in the UNS and reflected in the repository allows new applications to be introduced in the appropriate context without reorganizing the equipment already integrated into OpenFactory.

The factory project now contains the configuration of OpenFactory, the UNS schema, runtime and connector deployment definitions, and definitions of devices and applications. The next section addresses the maintenance of this common factory description through version control.
