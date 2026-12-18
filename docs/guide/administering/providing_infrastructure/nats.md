# 2.3. NATS

NATS provides the messaging infrastructure for the OpenFactory asset fan-out layer. The OpenFactory Asset Forwarders publish live asset events to NATS, and applications subscribe to the events of the assets they need.

The NATS infrastructure is provided by the Administrator. Its use by the Asset Router and Asset Forwarders is configured by the Manager.

## Providing the messaging infrastructure

A factory may use a single NATS cluster or distribute live events across multiple clusters. A small installation may use a single NATS server. The arrangement should reflect the expected event rate, number of consumers and operational availability requirements.

Provide the NATS client connection URLs grouped according to the clusters intended for OpenFactory. The Manager uses this information to establish the logical cluster names and corresponding `NATS_CLUSTER_*` variables for the Asset Router and Asset Forwarders.

For example, a logical cluster named `C1` can be represented by `NATS_CLUSTER_C1` and may contain one or more comma-separated server URLs. The same cluster configuration must be used by the router and the forwarders. The deployment procedure is described in {doc}`/guide/managing/factories_as_code/deploying_runtime/asset_router` and {doc}`/guide/managing/factories_as_code/deploying_runtime/asset_forwarders`.

```{important}
The Asset Router returns NATS connection information to asset event consumers. It does not relay the events. The returned endpoint must be usable by those consumers, including applications or SDK clients outside the OpenFactory virtual network where applicable. The fact that a forwarder can connect to NATS does not establish that consumers can connect to it.
```

The fan-out layer serves live event distribution. Kafka, rather than NATS, is the persistent source of OpenFactory asset events. The availability and capacity of NATS can be planned separately from the Kafka and ksqlDB infrastructure.

## Readiness and handover

Verify NATS client connectivity and the ability to publish and receive messages under the intended access policy. Include the network environments of both the forwarders and the consumers. If multiple server URLs are provided for a cluster, ensure that the relevant endpoints are accessible during normal operation and the intended failover scenarios.

Provide the Manager with:

- The available NATS clusters and their client connection URLs.
- The agreed authentication, transport and subject access policies supported by the intended OpenFactory clients.
- Any network or capacity constraints.

The Manager verifies the complete path from Kafka through the deployed forwarders to NATS consumers after deploying the asset fan-out layer.

## Official documentation

- [NATS documentation](https://docs.nats.io/)
