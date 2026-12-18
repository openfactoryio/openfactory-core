# 1.5. Supporting infrastructure services

In addition to Docker, Kafka and ksqlDB, OpenFactory uses NATS to distribute live asset events. Other infrastructure services provide additional capabilities, such as application exposure through Traefik and operational monitoring through Prometheus.

These services are not OpenFactory components. They provide generic capabilities that are used by OpenFactory. The Administrator provides and maintains the services, while the Manager configures how the factory uses them.

## NATS — Live asset event distribution

[NATS](https://nats.io/) is a messaging system that supports communication between publishers and subscribers. A publisher sends messages to a named subject, and interested subscribers receive messages published to that subject.

OpenFactory uses NATS in its asset fan-out layer, introduced in {doc}`openfactory_runtime`. Asset Forwarders publish asset events to NATS, allowing multiple consumers to independently subscribe to the events of an asset.

For example, a dashboard, an alarm application and an analytics application may all subscribe to events from the same machine. Adding another consumer does not require a new connection to the machine or an additional consumer of the Kafka asset stream for that application.

Kafka and NATS serve different purposes in OpenFactory:

| Service | Role in OpenFactory |
| --- | --- |
| Kafka | Persistent event storage and the foundation for stream processing. |
| NATS | Scalable distribution of live asset events to interested consumers. |

NATS does not replace Kafka as the system of record. The use of NATS for live event delivery allows the serving layer to be scaled independently of the streaming backbone.

The Administrator provides the NATS infrastructure and its connection information. The Manager configures the Asset Forwarders and Asset Router with a consistent description of the available NATS clusters. The resulting connection information must identify endpoints reachable by the intended consumers.

## Traefik — Access to OpenFactory applications

[Traefik](https://traefik.io/) is an HTTP reverse proxy. It receives incoming HTTP requests and forwards them to the appropriate application service.

An OpenFactory cluster may host many applications providing web interfaces or HTTP APIs. Rather than publishing a separate host port for each application, OpenFactory uses Traefik as a common entry point for exposed applications.

```{mermaid}
flowchart LR
    Client[Browser or HTTP client] --> Traefik[Traefik]
    Traefik --> Dashboard[Machine dashboard]
    Traefik --> OtherApp[Other web application]
```

When an application is configured for exposure, OpenFactory generates the routing configuration through Docker labels. Traefik discovers this configuration and routes incoming requests to the corresponding application. In a factory deployment, application hostnames are constructed using the configured OpenFactory base domain.

The Administrator provides Traefik, the associated network and DNS configuration, and the infrastructure-level security mechanisms. The Manager selects which applications require exposure and defines their routing configuration, including the internal application port and, where appropriate, an alias hostname.

```{admonition} Application exposure
:class: note

{fas}`globe` Exposing an application through Traefik provides an HTTP access route. It does not by itself grant authorization to use the application or imply that the application is accessible from the public Internet.
```

Application routing and its configuration are described in {doc}`/guide/applications/routing` and {doc}`/guide/applications/definition`.

## Prometheus — Monitoring the deployed system

[Prometheus](https://prometheus.io/) collects and stores time series of metrics exposed by software services. These metrics can be queried and used to evaluate monitoring and alerting rules.

OpenFactory components can expose operational metrics, for example the rate of processed events or the number of connected devices. Prometheus periodically collects these metrics from the corresponding endpoints.

As described in {doc}`openfactory_runtime`, OpenFactory supports automatic discovery of metrics endpoints using a mechanism appropriate to the deployment environment. Individual scrape targets do not need to be maintained manually for each deployment.

```{admonition} Operational metrics and asset data
:class: note

{fas}`chart-line` A machine's temperature or production counter is asset data in OpenFactory. The rate of events processed by a gateway is an example of an operational metric. Prometheus supports observation of the operation of the system; it is not the OpenFactory asset event store.
```

The Administrator provides and maintains Prometheus and establishes the authorized connectivity required for monitoring. The Manager defines the monitoring requirements of the factory and configures the factory-specific monitoring integration. Prometheus must be able to access the appropriate discovery mechanism and reach the metrics endpoints.

Further information on the registry-based discovery mechanism is available in {doc}`/api/monitoring/index`. Factory monitoring and troubleshooting are discussed later in the Manager guide.

## Supporting services in the SDK environment

In {doc}`/discover/hello_world`, the SDK started NATS, Traefik and Prometheus as part of `spinup`. This provided the supporting infrastructure without requiring a separate installation of these services.

The machine dashboard was accessible from the host computer through the HTTP port forwarded by VS Code. The SDK uses path-based routing through `localhost`, which allows applications to be accessed without manually configuring hostnames on the host computer.

This is a convenient development arrangement. In an actual factory, the supporting services and their connectivity are provided by the Administrator, and OpenFactory is configured to use them according to the deployment environment.

The following section introduces the factory-specific components that use the framework and its supporting infrastructure.
