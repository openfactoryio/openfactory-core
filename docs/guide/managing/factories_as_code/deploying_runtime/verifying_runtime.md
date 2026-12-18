# 2.8.4. Verifying the OpenFactory runtime

Before integrating equipment, verify the individual components and their interactions:

| Check | Expected result |
| --- | --- |
| Kafka topics | The intended topics, partition counts and policies are present. |
| ksqlDB topology | The required streams and tables exist and persistent queries are running. |
| Asset Router | The route lookup returns the expected NATS cluster and endpoint. |
| NATS connectivity | The returned endpoint is reachable from the clients and forwarders that use it. |
| OpenFactory runtime application | `ofa apps ls` reports the Asset Forwarder as `AVAILABLE`. |
| Asset Forwarder | Logs confirm partition assignment and do not indicate persistent Kafka or NATS communication errors. |

Inspect the registered Asset Forwarder:

```bash
ofa asset inspect ASSET_FORWARDER
```

Verify that the `avail` attribute indicates `AVAILABLE`. This command also exercises the queryable asset state. The Asset Router is deployed as a Docker service, not as an OpenFactory application, and is verified separately.

The individual checks establish the prerequisites for integrating equipment. They are not a substitute for end-to-end verification of asset events once an actual device or application is deployed.

## The factory project after runtime deployment

The project now contains the definitions and procedures required to establish the OpenFactory runtime. For the example organization, the relevant files are:

```text
my-factory-project/
├── README.md
├── .gitignore
├── .ofaenv
├── platform/
│   └── infra/
│       ├── topics.yml
│       ├── asset-router.yml
│       └── app_asset_forwarder.yml
└── my-factory/
    └── uns.yml
```

The topic configuration file is an example of how the Kafka topic definitions can be maintained. Record the required deployment order and any infrastructure-specific procedures in `README.md`. Other directories are introduced only when needed.

```{admonition} OpenFactory runtime established
:class: note

{fas}`server` Once the runtime checks succeed, the common OpenFactory services are available for integrating industrial equipment and deploying factory-specific applications.
```

In the SDK sandbox, these runtime deployment tasks are performed by `spinup`, as illustrated in {doc}`/discover/hello_world`. The explicit deployment procedures in Section 2.8 are intended for the Manager's operational factory environment.

The next section introduces the integration of physical devices, including the deployment of the connectors required by their communication interfaces.
