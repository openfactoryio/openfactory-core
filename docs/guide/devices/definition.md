# Device Definition

OpenFactory devices represent equipment integrated into the factory. Like {doc}`/guide/applications/definition`, they are defined declaratively using YAML.

A device definition specifies:

- The identity of the equipment as an OpenFactory asset.
- Its logical context in the Unified Namespace (UNS).
- Its communication interface and the information to be acquired through that interface.

The definition describes the equipment and its integration, not how to install or operate the physical equipment. Depending on the communication protocol, OpenFactory either deploys the required integration components or registers the device with separately deployed connector services.

````{admonition} Minimal Example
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
````

The example describes an OPC UA device with one monitored variable. The endpoint and node identifier are illustrative and must correspond to the actual equipment. The UNS metadata can be omitted when the intended logical context can be derived from the configured UNS schema and the asset UUID.

## Schema overview

A device configuration file contains a top-level `devices` mapping. Each entry in the mapping defines an individual device. Its key is a name used to distinguish the definitions within the file.

| Entry | Required | Purpose |
| --- | --- | --- |
| `uuid` | Yes | Unique identifier of the device as an OpenFactory asset. |
| `uns` | No | Logical context of the device in the Unified Namespace. |
| `connector` | Yes | Protocol-specific configuration describing how the equipment is integrated. |

## UUID

The `uuid` identifies the device throughout OpenFactory. It must be unique among the assets of the factory. The key under `devices` is not the asset UUID and does not determine the device's UNS identifier.

```yaml
uuid: MACHINE-001
```

Choose a consistent identifier for the equipment. Its UUID is independent of its physical network address and its logical position in the factory.

## UNS (Unified Namespace)

The optional `uns` mapping assigns the device to a logical role in the factory. The structure and admissible values depend on the configured UNS schema.

With the example schema introduced in {doc}`/guide/managing/factories_as_code/unified_namespace`:

```yaml
uuid: MACHINE-001
uns:
  area: machining
  line: line-1
  asset: machine-01
```

OpenFactory constructs the asset's UNS identifier:

```text
my-factory/machining/line-1/machine-01
```

The fixed `factory` value comes from the schema. If `asset` is omitted, the UUID is used as its value. Intermediate levels can be omitted according to the rules of the schema, but specified levels must not introduce gaps in the logical hierarchy. Do not include attributes of the device in the `uns` mapping: attribute names are added to the asset's namespace by OpenFactory.

If the `uns` mapping is omitted, OpenFactory still validates the device against the configured namespace and derives its logical identity.

## Connector

The required `connector` mapping contains a `type` entry that selects the integration mechanism. All other connector entries depend on this type.

| Type | Communication interface | Configuration reference |
| --- | --- | --- |
| `mtconnect` | MTConnect agent, optionally deployed by OpenFactory with an existing or deployed adapter. | {doc}`mtconnect` |
| `opcua` | OPC UA server accessed by an OPC UA gateway. | {doc}`opcua` |
| `shdr` | SHDR data stream accessed by an SHDR gateway. | {doc}`shdr` |

Select the connector that corresponds to the actual equipment interface. For OPC UA and SHDR devices, the shared coordinator and gateway services are defined separately as OpenFactory applications; they are not configured by adding application deployment settings to the device definition.

Connector-specific deployment procedures and connectivity prerequisites are described in {doc}`/guide/managing/factories_as_code/integrating_devices` and the respective connector documentation.

## Multiple devices

A configuration file may contain multiple device definitions, including devices that use different connector types. Each definition has its own UUID, UNS information and connector configuration.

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

  machine-02:
    uuid: MACHINE-002
    uns:
      area: machining
      line: line-1
      asset: machine-02
    connector:
      type: shdr
      host: machine-02.example.com
      port: 7878
      data:
        execution:
          tag: Execution
          type: Events
```

Alternatively, each device can be maintained in its own YAML file. The file and directory organization is a convention of the factory repository, as described in {doc}`/guide/managing/factories_as_code/factory_repository`.

## Configuration validation

When loading device definitions for integration, OpenFactory validates the required entries and their types, the connector-specific configuration, and the UNS metadata. Unrecognized fields in the individual device definitions are rejected. Duplicate device UUIDs within the configuration file are also rejected.

Configuration validation does not establish that the equipment is reachable, that the indicated nodes or data points exist, or that the required connector services are available. Those conditions are verified during integration.

```{seealso}
- {doc}`/api/schemas/devices`
- {doc}`/api/schemas/connectors`
```
