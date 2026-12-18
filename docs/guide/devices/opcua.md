# OPC UA Connector Configuration

The OPC UA connector integrates equipment exposing an OPC UA server. An OpenFactory gateway connects to the server, acquires information from configured nodes and publishes it as OpenFactory asset data. The coordinator and gateway services are deployed separately as OpenFactory applications.

## Minimal example

```yaml
devices:
  machine-01:
    uuid: MACHINE-001
    connector:
      type: opcua
      server:
        uri: opc.tcp://machine-01.example.com:4840
      variables:
        status:
          node_id: "ns=2;s=Status"
          tag: Status
```

The gateway subscribes to the specified OPC UA variable. Its value is represented by the OpenFactory asset attribute `status` with the tag `Status`.

## Connector entries

| Entry | Required | Purpose |
| --- | --- | --- |
| `type` | Yes | Must be `opcua`. |
| `server` | Yes | OPC UA server endpoint and default subscription parameters. |
| `constants` | No | Values read when the gateway establishes monitoring. |
| `variables` | No | Values monitored by data-change subscriptions. |
| `events` | No | Nodes from which OPC UA events are received. |
| `methods` | No | Nodes from which the gateway discovers OPC UA methods. |

All four information sections are optional mappings. Include the sections appropriate to the equipment and the information required by the factory.

## Server

The server mapping contains the required `uri` entry and an optional `subscription` mapping.

```yaml
server:
  uri: opc.tcp://machine-01.example.com:4840
  subscription:
    publishing_interval: 200
    queue_size: 10
    sampling_interval: 25
```

The server URI must identify an endpoint reachable from the OPC UA gateway.

### Default subscription parameters

| Entry in `subscription` | Default | Purpose |
| --- | --- | --- |
| `publishing_interval` | 100 ms | Requested OPC UA subscription publishing interval. |
| `queue_size` | 1 | Default queue size per monitored variable. |
| `sampling_interval` | 0 ms | Default sampling interval per monitored variable. |

All three parameters are optional. The server determines the effective subscription and monitored item settings it supports. A sampling interval of 0 is passed to the OPC UA server, which determines the effective sampling behavior.

Individual variables can override the default queue size and sampling interval. Publishing interval is configured at the server subscription level. Choose these settings together with the equipment specialist according to the required resolution, expected event rate and server capabilities.

The server configuration in this release does not expose authentication or certificate configuration entries. Confirm that the gateway can use the endpoint under the factory's security policy. Do not weaken the security of production equipment to accommodate an unsupported connection mechanism.

## Identifying OPC UA nodes

Each entry in `constants`, `variables`, `events` and `methods` must contain exactly one of the following:

| Entry | Purpose |
| --- | --- |
| `node_id` | OPC UA node identifier as a string. The supported formats are `ns=<index>;i=<identifier>` for numeric identifiers and `ns=<index>;s=<identifier>` for string identifiers. |
| `browse_path` | Hierarchical browse path beginning with `0:Root`, followed by slash-separated segments in the form `namespaceIndex:BrowseName`. |

For example:

```yaml
variables:
  temperature:
    node_id: "ns=2;i=1050"
    tag: Temperature
  pressure:
    browse_path: "0:Root/0:Objects/2:Sensors/2:Pressure"
    tag: Pressure
```

The namespace indexes, identifiers and browse names must correspond to the actual server. Browse paths must use the namespace-qualified browse names, not an arbitrary logical UNS path. Avoid spaces around the colon or at the boundaries of individual path segments.

Names within these sections must be distinct, including across sections. The same node identifier or browse path must not appear twice within a section, but it may be referenced in separate sections with different local names.

## Constants

Constants are values acquired when the gateway starts monitoring the device (and read again when monitoring is re-established), rather than continuously monitored.

```yaml
constants:
  model:
    node_id: "ns=2;s=Model"
    tag: Model
  serial_number:
    browse_path: "0:Root/0:Objects/2:Device/2:SerialNumber"
    tag: SerialNumber
```

Each constant requires one node reference and a `tag`. The mapping key becomes the OpenFactory attribute identifier, and `tag` specifies its semantic label. The values are read from the server, not supplied as literals in the YAML file.

## Variables

Variables are monitored through an OPC UA data-change subscription. Each variable requires one node reference and a `tag`. The mapping key becomes its OpenFactory attribute identifier.

| Additional entry | Default | Purpose |
| --- | --- | --- |
| `access_level` | `ro` | `ro` for read-only, `rw` to allow writing through OpenFactory when the server permits it. |
| `queue_size` | Server subscription default | Overrides the monitored item's queue size. |
| `sampling_interval` | Server subscription default | Overrides the monitored item's sampling interval, in milliseconds. |
| `deadband` | 0.0 | Absolute change threshold for numeric samples, in the units of the value. |

The following example overrides the subscription defaults for one variable:

```yaml
variables:
  temperature:
    node_id: "ns=2;i=1050"
    tag: Temperature
    queue_size: 5
    sampling_interval: 50
    deadband: 0.1
```

The gateway suppresses numeric samples whose absolute difference from the last accepted valid numeric sample is less than or equal to the deadband. This is gateway-side filtering, not a server-side filter. Non-numeric values and booleans are treated as OpenFactory events rather than samples.

### Read and write access

Variables are read-only through OpenFactory unless `access_level: rw` is explicitly specified. A writable configuration does not grant write permission on the OPC UA server; the gateway also checks the server-side access level before enabling writes.

Only configure writable variables where the intended operation and access arrangements have been agreed with the equipment specialist. Keep variables read-only for monitoring use cases.

## Events

The `events` mapping identifies nodes that emit OPC UA events. Each entry contains a node reference but no `tag`, access-level or subscription override.

```yaml
events:
  device_events:
    node_id: "ns=2;s=DeviceEvents"
```

The gateway subscribes to the event source and constructs OpenFactory event attributes using information supplied by the event, including its source and type. Unlike variables, the local mapping key is not the resulting event attribute identifier.

## Methods

The `methods` mapping identifies objects from which the gateway discovers OPC UA methods. Each entry contains only a node reference. Individual methods and their arguments are not specified in the YAML definition.

```yaml
methods:
  device_information:
    browse_path: "0:Root/0:Objects/2:Device/2:Information"
```

The gateway discovers methods on the referenced object and exposes them through the OpenFactory asset command mechanism. The mapping key names the method source, not a single method or command. Command names are derived from the discovered method names.

```{important}
A method source can expose multiple methods. Include only objects whose discovered methods are intended to be made available through OpenFactory, and coordinate the authorized use of these commands with the equipment specialist. Defining methods is not necessary for a monitoring-only integration.
```

## Integration requirements

Use the server address and node information obtained from the actual equipment interface. Ensure the OPC UA coordinator and gateway services are deployed, and the gateway can connect to the server and access the selected nodes.

See {doc}`/guide/managing/factories_as_code/integrating_devices` for the device integration procedure and the [OPC UA connector documentation](https://github.com/openfactoryio/openfactory-connectors/tree/v0.6.8/src/connectors/opcua) for configuration of the shared connector services.

```{seealso}
- {doc}`/api/schemas/connectors.opcua`
```
