# 2.8. Deploying the OpenFactory runtime

The factory project now contains the OpenFactory configuration and a Unified Namespace schema. Before integrating equipment and deploying factory-specific applications, establish the OpenFactory runtime on the infrastructure provided by the Administrator.

As described in {doc}`../framework/openfactory_runtime`, this involves configuring the streaming foundation and establishing the asset fan-out layer. The corresponding deployment definitions and procedures are maintained in the factory repository. Operational monitoring and scaling are covered separately when discussing the management of a running factory.

The examples in this section target OpenFactory v0.6.8 and use the repository organization established in {doc}`factory_repository`. Execute the commands from the root of the factory project with the Python virtual environment activated.

## Deployment prerequisites

Before starting the deployment, confirm that:

- Kafka and ksqlDB are available and accessible using the endpoints configured in `.ofaenv`.
- The required Kafka administration permissions and tools are available.
- The NATS infrastructure is available, and the connection information has been obtained from the Administrator.
- The virtual network `factory-net` exists, as described in {doc}`factory_network`.
- The UNS schema `my-factory/uns.yml` is available.
- Kafka, ksqlDB and the configured NATS endpoints are accessible from the deployed containers or services.

The following figure illustrates the main deployment dependencies. The Kafka topics must be established before the ksqlDB processing topology. The Asset Router must be accessible before starting the OpenFactory applications that depend on it.

```{mermaid}
flowchart LR
    Kafka[Kafka topics] --> KSQL[ksqlDB topology]
    NATS[NATS infrastructure] --> Router[Asset Router]
    KSQL --> Apps[OpenFactory runtime applications]
    Router --> Apps
    NATS --> Apps
```

The following subsections describe the deployment and verification of the individual runtime components. Follow them in the order presented.

```{toctree}
:maxdepth: 1

deploying_runtime/streaming_foundation
deploying_runtime/asset_router
deploying_runtime/asset_forwarders
deploying_runtime/verifying_runtime
```
