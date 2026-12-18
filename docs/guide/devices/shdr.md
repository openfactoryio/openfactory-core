# SHDR Connector Configuration

The SHDR connector integrates equipment that exposes an SHDR data stream. An OpenFactory gateway connects directly to the SHDR server, acquires the configured data points and publishes them as OpenFactory asset data. The coordinator and gateway services are deployed separately as OpenFactory applications.

This integration is different from the MTConnect connector: it acquires the SHDR stream directly, without deploying an MTConnect agent.

## Minimal example

```yaml
devices:
  machine-02:
    uuid: MACHINE-002
    connector:
      type: shdr
      host: machine-02.example.com
      port: 7878
      data:
        execution:
          tag: Execution
          type: Events
```

The gateway connects to the SHDR server and publishes values for the incoming data point identified by the key `execution`. They become the `execution` attribute of the OpenFactory asset with the tag `Execution`.

## Connector entries

| Entry | Required | Purpose |
| --- | --- | --- |
| `type` | Yes | Must be `shdr`. |
| `host` | Yes | Hostname or IP address of the SHDR server. |
| `port` | Yes | SHDR server port, from 1 to 65535. |
| `data` | No | Mapping of incoming SHDR data point names to their OpenFactory definitions. Defaults to an empty mapping. |

## Data points

The `data` mapping describes which data points are acquired and how they are represented in OpenFactory.

Each data point requires:

| Entry | Purpose |
| --- | --- |
| `tag` | Semantic label associated with the asset attribute. |
| `type` | OpenFactory attribute type, either `Samples` or `Events` (case-sensitive). |

The mapping key must match the incoming SHDR key exactly. It also becomes the OpenFactory attribute identifier; the `tag` does not rename the incoming data point.

For example, the following fragment configures three data points within a connector:

```yaml
data:
  temperature:
    tag: Temperature
    type: Samples
  execution:
    tag: Execution
    type: Events
  controller_mode:
    tag: ControllerMode
    type: Events
```

Use `Samples` for measured values and `Events` for state or other event values, according to the actual information exposed by the equipment. The server supplies the values; they are not specified in the definition.

Unconfigured incoming data points are ignored by the gateway. An omitted or empty `data` mapping is valid but does not select any SHDR data points to publish. The gateway manages the asset's availability independently.

## Integration requirements

The host, port and data point names must correspond to the equipment's SHDR interface. The gateway must be able to reach the SHDR server from its execution environment.

See {doc}`/guide/managing/factories_as_code/integrating_devices` for the general device integration procedure and the [SHDR connector documentation](https://github.com/openfactoryio/openfactory-connectors/tree/v0.6.8/src/connectors/shdr) for configuration and deployment of the shared connector services.

```{seealso}
- {doc}`/api/schemas/connectors.shdr`
```
