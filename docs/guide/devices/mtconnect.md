# MTConnect Connector Configuration

The MTConnect connector integrates equipment through an MTConnect agent. OpenFactory deploys a Kafka producer that reads the information provided by the agent and publishes it as OpenFactory asset events.

There are three possible configurations:

- An existing external MTConnect agent.
- An MTConnect agent deployed by OpenFactory, connected to an existing adapter.
- An MTConnect agent and an adapter both deployed by OpenFactory.

The appropriate configuration depends on the interfaces supplied by the equipment. The MTConnect agent and adapter configurations do not apply to OPC UA or SHDR device definitions.

## Minimal example: existing agent

If the equipment already provides an MTConnect agent, identify its address and port:

```yaml
devices:
  machine-01:
    uuid: MACHINE-001
    connector:
      type: mtconnect
      agent:
        ip: 192.0.2.10
        port: 5000
```

OpenFactory uses the existing agent and deploys the Kafka producer. It does not deploy an additional agent or adapter. The existing agent must be accessible from the producer's execution environment.

## Connector entries

| Entry | Required | Purpose |
| --- | --- | --- |
| `type` | Yes | Must be `mtconnect`. |
| `agent` | Yes | Configuration of the MTConnect agent. |

### Agent

| Entry | Required | Purpose |
| --- | --- | --- |
| `ip` | Conditional | Address of an existing agent. Omit when OpenFactory is to deploy the agent. |
| `port` | Yes | Port of an existing agent, or the published port of an agent deployed by OpenFactory. |
| `device_xml` | Conditional | Device model XML file. Required for an agent deployed by OpenFactory. |
| `adapter` | Conditional | Adapter definition. Required for an agent deployed by OpenFactory. |
| `deploy` | No | CPU resources and placement of the Kafka producer and, when deployed, the agent. |

When `ip` is specified, do not specify `device_xml` or `adapter`.

In the current integration, a port of `443` for an external agent selects HTTPS; other ports select HTTP. The address should not include a URL scheme or port.

For an agent deployed by OpenFactory, the configured `port` is published through Docker. The agent listens internally on port 5000 and the producer accesses it on the OpenFactory network. Choose a published port that is available and permitted by the factory's network policy.

### Adapter

The adapter configuration is part of the `agent` mapping for an agent deployed by OpenFactory.

| Entry | Required | Purpose |
| --- | --- | --- |
| `ip` | One of `ip` or `image` | Address of an existing adapter. |
| `image` | One of `ip` or `image` | Container image to deploy for the adapter. |
| `port` | Yes | Port on which the adapter accepts the agent's connection. |
| `environment` | No | List of environment variables for an adapter deployed by OpenFactory, expressed as `NAME=value`. |
| `deploy` | No | CPU resources and placement for an adapter deployed by OpenFactory. |

Specify exactly one of `ip` or `image`. If an existing adapter is used, its lifecycle and its own configuration remain independent of OpenFactory.

## Agent deployed with an existing adapter

When the equipment provides an adapter but not an agent, OpenFactory can deploy the agent. Supply the device model and the existing adapter's connection settings.

The following is an alternative `connector` block within a device definition:

```yaml
connector:
  type: mtconnect
  agent:
    port: 5001
    device_xml: machine-01.xml
    adapter:
      ip: 192.0.2.11
      port: 7878
```

The XML file defines the MTConnect representation of the equipment, including its components and data items. It must match the information provided by the adapter. A relative local path such as `machine-01.xml` is resolved relative to the YAML device configuration file, not the current working directory.

Maintain the XML file alongside the device definition in the factory repository, or otherwise make it accessible to the deployment tool. The definition of MTConnect device models themselves is outside the scope of this configuration reference.

## Agent deployed with an adapter image

If an adapter has been supplied as a container image, OpenFactory can deploy both the agent and the adapter:

```yaml
connector:
  type: mtconnect
  agent:
    port: 5001
    device_xml: machine-01.xml
    adapter:
      image: registry.example.com/factory/machine-adapter:1.0.0
      port: 7878
      environment:
        - MACHINE_HOST=machine-01.example.com
```

The image and its environment variables are illustrative. Use the image, parameters and device model supplied for the actual adapter. The adapter must be able to communicate with the equipment from its execution environment.

## Deployment configuration

The optional `deploy` mapping can be used on `agent` and on an adapter that OpenFactory deploys. For example, the following fragment can be placed under `agent`:

```yaml
deploy:
  resources:
    reservations:
      cpus: 0.5
    limits:
      cpus: 1.0
  placement:
    constraints:
      - node.labels.zone == machining
```

The CPU reservation and limit default to 0.5 and 1.0 respectively in the current MTConnect deployment implementation. Placement constraints apply to Swarm services and coordinate where the workloads can run.

The `agent.deploy` settings also apply to the associated Kafka producer, including when the MTConnect agent is external. They do not modify an existing external agent. The `adapter.deploy` settings apply only to an adapter deployed by OpenFactory.

```{note}
In OpenFactory v0.6.8, the MTConnect integration deploys one instance of each managed agent, adapter and Kafka producer. Although the common deployment schema accepts `replicas`, memory and open-file limits, the MTConnect implementation does not use those settings. The deployment behavior described for OpenFactory applications must not be assumed to apply in full to these components.
```

## Integration requirements

The agent must provide an MTConnect interface that corresponds to the equipment. For a deployed agent, the adapter and the device XML must describe the same interface. For an existing agent, the device definition itself does not enumerate the data items: the information is acquired from the agent.

For the factory deployment procedure, refer to {doc}`/guide/managing/factories_as_code/integrating_devices`.

```{seealso}
- {doc}`/api/schemas/connectors.mtconnect`
- {doc}`/api/schemas/common`
```
