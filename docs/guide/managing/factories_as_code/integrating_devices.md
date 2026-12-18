# 2.9. Integrating devices

With the OpenFactory runtime established, industrial equipment can be integrated into the factory. The objective is to make the information provided by existing equipment available through OpenFactory, independently of its communication protocol.

Integrating a device does not install or start the physical equipment. The equipment and its communication interface must already be available.

## Identifying the communication interface

Before integrating a device, establish its identity, its logical position in the factory and the information to be acquired. Identify the communication protocol, the address of the equipment and the information exposed by its interface, using the documentation of the equipment or in collaboration with the person responsible for it.

OpenFactory supports different integration mechanisms, including OPC UA, SHDR and MTConnect. The choice depends on the interface provided by the equipment.

In the example factory introduced in {doc}`unified_namespace`, assume that `machine-01` provides its operational status through an OPC UA server. The following procedure illustrates the integration of this machine.

## Preparing the OPC UA connector

The OPC UA connector consists of two types of OpenFactory applications:

- A coordinator, which assigns devices to gateways.
- Gateways, which communicate with the equipment and publish its information to OpenFactory.

A single coordinator and a single gateway are sufficient for this introductory example. A gateway can serve more than one device; it is not necessary to deploy a gateway for each machine.

```{mermaid}
flowchart LR
    Coordinator[OPC UA coordinator] -->|Device assignments| Gateway[OPC UA gateway]
    Machine[Machine] -->|OPC UA data| Gateway
    Gateway -->|Asset events| Kafka[Kafka]
```

The gateway must be able to reach the OPC UA server from its deployment environment, not just from the Manager's workstation. Establish the required connectivity and access to the equipment in collaboration with the Administrator and the equipment specialist where necessary.

### Deployment prerequisites

The OpenFactory runtime deployed in {doc}`deploying_runtime` must be operational. The OPC UA coordinator creates its own device assignment tables in ksqlDB when it starts. Ensure that the infrastructure permits the creation of the corresponding Kafka topic and processing definitions.

`````{tab-set}
:sync-group: deployment-platform

````{tab-item} Docker Swarm
:sync: swarm

No additional OpenFactory runtime application is needed for the OPC UA connector in this example.
````

````{tab-item} Standalone Docker
:sync: docker

In OpenFactory v0.6.8, the OPC UA coordinator and gateway register their metrics endpoints during initialization. Due to a known issue ([#503](https://github.com/openfactoryio/openfactory-core/issues/503)), these applications cannot complete their initialization on standalone Docker without a deployed Metrics Registry.

As a temporary workaround, deploy the Metrics Registry before starting these applications. This is not a general OpenFactory runtime dependency.

Create `platform/infra/app_prometheus_metrics_registry.yml` if the registry has not already been deployed:

```yaml
apps:
  prometheus_metrics_registry:
    uuid: PROMETHEUS-METRICS-REGISTRY
    image: ghcr.io/openfactoryio/prometheus-metrics-registry:${OPENFACTORY_VERSION}
    networks:
      - factory-net
```

Deploy the registry and check that it is available:

```bash
ofa apps up platform/infra/app_prometheus_metrics_registry.yml
ofa apps ls
```

Inspect the registry as an OpenFactory asset:

```bash
ofa asset inspect PROMETHEUS-METRICS-REGISTRY
```

Verify that its `avail` attribute indicates `AVAILABLE`. The registry can be used for this prerequisite without configuring Prometheus. Monitoring integration and scaling are covered later in the guide.
````

`````

### Describing and deploying the connector

The connector is shared by the OPC UA devices of the factory. In the repository organization established in {doc}`factory_repository`, maintain its deployment definition separately from the individual devices. For this example, introduce a `platform/connectors/` directory:

```bash
mkdir -p platform/connectors
```

Create `platform/connectors/app_opcua_connector.yml`:

```yaml
apps:
  opcua-coordinator:
    uuid: OPCUA-COORDINATOR
    image: ghcr.io/openfactoryio/opcua-coordinator:${OPENFACTORY_VERSION}
    networks:
      - factory-net

  opcua-gateway-1:
    uuid: OPCUA-GATEWAY-1
    image: ghcr.io/openfactoryio/opcua-gateway:${OPENFACTORY_VERSION}
    networks:
      - factory-net
```

Both components are deployed as OpenFactory applications. Their images use the same OpenFactory release as the deployment tool. Since they serve the factory as a whole, no area or line is specified in their UNS information.

From the root of the factory project, deploy the connector:

```bash
ofa apps up platform/connectors/app_opcua_connector.yml
```

Inspect the coordinator and gateway:

```bash
ofa asset inspect OPCUA-COORDINATOR
ofa asset inspect OPCUA-GATEWAY-1
```

Verify that the `avail` attribute of both applications indicates `AVAILABLE`. Check the coordinator logs for registration of the gateway before integrating a device. If initialization is still in progress, repeat the checks before proceeding.

The example uses the same deployment definition for Docker Swarm and standalone Docker. The deployment tool selects the appropriate mechanism according to the OpenFactory configuration.

For connector-specific deployment and configuration details, consult the [OPC UA connector documentation](https://github.com/openfactoryio/openfactory-connectors/tree/v0.6.8/src/connectors/opcua).

## Describing the device

Create the directory corresponding to the first machining line if it does not already exist:

```bash
mkdir -p my-factory/machining/line-1
```

Create `my-factory/machining/line-1/dev_machine-01.yml`:

```yaml
devices:
  machine-01:
    uuid: MACHINE-001
    uns:
      area: machining
      line: line-1
      asset: machine-01
    connector:
      type: opcua
      server:
        uri: opc.tcp://machine-01.example.com:4840
      variables:
        status:
          node_id: "ns=2;s=Status"
          tag: Status
```

The `devices` entry contains one or more device definitions. Each definition specifies:

| Entry | Purpose |
| --- | --- |
| `uuid` | Identifies the device as an OpenFactory asset. |
| `uns` | Associates the asset with its logical role in the factory. |
| `connector` | Describes the communication interface and the information to acquire. |

The UNS identifier of this machine is `my-factory/machining/line-1/machine-01`, as established in {doc}`unified_namespace`.

The OPC UA server address and node identifier are illustrative. Replace them with values corresponding to the actual equipment. In this example, the gateway acquires a single variable, represented by the OpenFactory attribute `status`.

This short example illustrates only a small subset of the available configuration entries. For complete schema details, consult {doc}`/api/schemas/devices` and {doc}`/api/schemas/connectors`, including {doc}`/api/schemas/connectors.opcua` for the communication protocol used here. The connector configuration must correspond to the actual equipment interface and its access requirements.

## Integrating the device

With the connector available and the device definition prepared, execute the following command from the project root:

```bash
ofa device up my-factory/machining/line-1/dev_machine-01.yml
```

OpenFactory reads the device definition and validates its configuration and UNS information. The OPC UA coordinator assigns the device to a gateway, which establishes communication with the equipment. The device is registered as an OpenFactory asset.

The same connector can be used for additional OPC UA devices. As introduced in {doc}`factory_repository`, once their definitions have been prepared, the devices of the entire line can be selected with:

```bash
ofa device up my-factory/machining/line-1
```

This selects the matching device configuration files in that directory and its subdirectories. It does not deploy the connector applications or the factory-specific applications.

## Verifying the device integration

Inspect the registered asset:

```bash
ofa asset inspect MACHINE-001
```

Verify that the machine is listed with its intended UNS identifier, that its availability is `AVAILABLE`, and that the `status` attribute is present and corresponds to the actual equipment. Observe changes when the machine status changes in the course of normal operation.

A successful deployment command indicates that the integration request has been processed by the deployment tool; it does not by itself establish that the gateway is communicating successfully with the equipment.

If the device is unavailable or the expected attribute is missing, check the coordinator and gateway availability, their logs, the equipment connectivity from the gateway, and the configured OPC UA node identifier. Do not change the operation of production equipment solely to test its integration without the necessary operational authorization.

```{admonition} Equipment integrated
:class: note

{fas}`industry` Once the machine is integrated, its information is available to OpenFactory applications through the asset model. Applications do not need to establish their own OPC UA connection to obtain this information.
```

## Integrating equipment using other protocols

The general approach remains the same for other supported communication interfaces: prepare the required integration mechanism, describe the equipment and verify its integration. The contents of the `connector` block and the supporting components depend on the selected protocol.

For example, the SHDR connector also uses a coordinator and gateways. MTConnect uses a different integration mechanism. Consult the corresponding [connector deployment documentation](https://github.com/openfactoryio/openfactory-connectors/tree/v0.6.8/src/connectors) and {doc}`/api/schemas/connectors` when preparing definitions for other equipment. Detailed equipment integration procedures are addressed later in the guide.

The connector and device definitions are now part of the common factory description. Changes to these definitions must be applied through deployment operations rather than simply modifying the repository.

The next section introduces the deployment of factory-specific applications that make use of the integrated equipment.
