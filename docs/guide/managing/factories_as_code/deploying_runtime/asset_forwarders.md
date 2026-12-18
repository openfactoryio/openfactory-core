# 2.8.3. Deploying the Asset Forwarders

The Asset Forwarders consume the Kafka asset event stream and publish its events to NATS. The number of forwarders is selected according to the partitioning of `ofa_assets`. In this example, the topic contains one partition and one forwarder is deployed.

Use the NATS cluster configuration established in {doc}`asset_router`.

Create `platform/infra/app_asset_forwarder.yml`:

```yaml
apps:
  asset_forwarder:
    uuid: ASSET_FORWARDER
    image: ghcr.io/openfactoryio/asset-forwarder:${OPENFACTORY_VERSION}
    environment:
      - LOG_LEVEL=INFO
      - NATS_CLUSTER_C1=nats://nats.example.com:4222
    networks:
      - factory-net
    deploy:
      replicas: 1
```

OpenFactory supplies the Kafka, ksqlDB and Asset Router endpoints from its effective deployment configuration. The NATS cluster configuration is specific to the forwarder and must agree with the configuration used by the router.

The image version is resolved by OpenFactory from the installed release. The forwarder belongs at the factory level of the UNS because no production area or line is specified. The definition is maintained under `platform/infra/` because the component supports the platform rather than a specific production line.

Deploy the forwarder:

```bash
ofa apps up platform/infra/app_asset_forwarder.yml
ofa apps ls
```

Check that `ASSET_FORWARDER` becomes `AVAILABLE`. Inspect its logs and confirm that it has received a Kafka partition assignment and can publish to the configured NATS infrastructure.

`````{tab-set}
:sync-group: deployment-platform

````{tab-item} Docker Swarm
:sync: swarm

```bash
docker service logs --tail 100 asset_forwarder
```
````

````{tab-item} Standalone Docker
:sync: docker

```bash
docker logs --tail 100 asset_forwarder
```
````
`````

The number of forwarder replicas must remain consistent with the partitioning of the asset stream. Deploying more forwarders than partitions leaves some consumers without a partition assignment. The use of operational metrics to guide scaling decisions is covered separately.

```{note}
In standalone Docker, the forwarder may report a metrics registration failure if the optional Metrics Registry has not been deployed (known issue [#503](https://github.com/openfactoryio/openfactory-core/issues/503)). In OpenFactory v0.6.8, this failure is caught without stopping event forwarding. Verify the Kafka partition assignment and NATS connectivity independently.
```
