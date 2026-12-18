# 2.5. Prometheus

Prometheus collects operational metrics exposed by services and applications. It may be integrated into an existing factory monitoring infrastructure or provided specifically for the factory.

Monitoring is an additional capability of OpenFactory. Prometheus is not required to deploy the streaming foundation or the asset fan-out layer.

## OpenFactory metrics discovery

OpenFactory provides a mechanism for identifying the metrics endpoints of the individual instances of deployed applications. The mechanism differs between Docker Swarm and standalone Docker, as described in {doc}`/guide/managing/framework/openfactory_runtime`.

### Docker Swarm

OpenFactory generates service labels from the metrics entries of application definitions. Prometheus can use Swarm service discovery, with the tasks role, to identify the individual running replicas and their metrics ports and paths.

The Prometheus configuration must select the relevant tasks and network addresses and use the declared metrics endpoints. Scraping a service's load-balanced endpoint instead of the individual tasks does not ensure that the metrics of all replicas are collected.

Native Swarm discovery requires authorized access to the Swarm management API. Use it only when this is the selected discovery mechanism and the required access has been approved. If the factory uses an existing discovery arrangement, additional Docker API access should not be granted merely for OpenFactory.

### Standalone Docker

In standalone Docker, OpenFactory's Metrics Registry provides an HTTP service discovery endpoint for registered metrics targets. Metrics registrations identify individual replicas and their metrics ports and paths; their information is maintained through Kafka and ksqlDB.

The Manager deploys the registry, where needed, as part of the OpenFactory runtime. Prometheus must be able to reach the registry's HTTP discovery endpoint (by default, `/prometheus/targets`) and must also be able to resolve and reach the targets returned by it. These addresses normally identify the individual application containers on the Docker network.

This mechanism requires no Docker API access by Prometheus.

```{note}
In OpenFactory v0.6.8, there is a known startup dependency on the Metrics Registry for certain connector services deployed on standalone Docker ([issue #503](https://github.com/openfactoryio/openfactory-core/issues/503)). The Manager's deployment procedure in {doc}`/guide/managing/factories_as_code/integrating_devices` describes the workaround. This does not require a running Prometheus installation.
```

## Connectivity and operation

Prometheus collects the metrics directly from their endpoints. Access to the discovery source alone is insufficient. For a Prometheus installation on separate infrastructure, ensure the discovered task or container addresses can actually be reached from the collector.

The Administrator provides the metrics collection infrastructure, including suitable capacity, storage, access and retention arrangements. The Manager configures the factory-specific discovery and monitoring requirements in coordination with the Administrator.

## Readiness and handover

If monitoring is required, verify that Prometheus is operational and that the intended discovery and scrape network paths can be established.

Provide the Manager with:

- The monitoring access information and the agreed discovery mechanism.
- The network from which metrics will be collected and any restrictions on reachable targets.
- The procedures for adding the factory's scrape configuration and any relevant operational limits.

The actual list of targets and successful collection from all relevant replicas can be verified once the OpenFactory applications have been deployed.

## Official documentation

- [Prometheus documentation](https://prometheus.io/docs/)
- [Prometheus configuration: service discovery and scrape configuration](https://prometheus.io/docs/prometheus/latest/configuration/configuration/)
