# 2.8.2. Deploying the Asset Router

The Asset Router and Asset Forwarders use the NATS infrastructure provided by the Administrator. In this example, a single NATS cluster is identified as `C1`, with the illustrative endpoint `nats://nats.example.com:4222`.

The environment variable `NATS_CLUSTER_C1` identifies the cluster and its connection information. Additional clusters can be configured using other variables with the `NATS_CLUSTER_` prefix. A cluster can contain several comma-separated server URLs.

The router and forwarders must use the same cluster names and hash ring configuration. The endpoint returned by the Asset Router must be accessible to the consumers of asset events, including clients running outside `factory-net` where applicable.

## Deploying the service

The Asset Router is a containerized HTTP service deployed directly through Docker, rather than through `ofa apps up`. Maintain its deployment definition with the other OpenFactory runtime definitions.

Create `platform/infra/asset-router.yml`:

```yaml
services:
  asset-router:
    image: ghcr.io/openfactoryio/asset-router:v0.6.8
    environment:
      - NATS_CLUSTER_C1=nats://nats.example.com:4222
    ports:
      - "8002:8002"
    networks:
      - factory-net

networks:
  factory-net:
    external: true
```

Adapt the NATS endpoint to the available infrastructure. The image tag is set explicitly to the OpenFactory release because this file is processed by Docker, not by OpenFactory. The external network refers to the network prepared earlier, rather than creating another network.

Deploy the service:

`````{tab-set}
:sync-group: deployment-platform

````{tab-item} Docker Swarm
:sync: swarm

```bash
docker stack deploy -c platform/infra/asset-router.yml ofa-router
```

Check the service and its running tasks:

```bash
docker stack services ofa-router
docker service ps ofa-router_asset-router
```
````

````{tab-item} Standalone Docker
:sync: docker

```bash
docker compose -f platform/infra/asset-router.yml -p ofa-router up -d
```

Check the running container:

```bash
docker compose -f platform/infra/asset-router.yml -p ofa-router ps
```
````
`````

Verify the router using the address configured in `ASSET_ROUTER_URL`. For example:

```bash
curl --fail http://192.168.1.10:8002/asset/TEST-ASSET
```

With the example NATS configuration, the response contains:

```json
{
  "asset_id": "TEST-ASSET",
  "cluster_name": "C1",
  "nats_url": "nats://nats.example.com:4222"
}
```

This request checks the routing service without requiring a registered asset. It does not establish that the returned NATS server is reachable or that asset events are being forwarded.
