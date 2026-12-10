# 2.8.1. Establishing the streaming foundation

## Preparing the Kafka topics

OpenFactory uses a set of Kafka topics for its asset streams and runtime information. The topics required by the OpenFactory processing topology must be prepared before deploying that topology.

The [Kafka topic definitions used by the OpenFactory SDK](https://github.com/openfactoryio/openfactory-sdk/blob/v0.6.8/.devcontainer/features/infra/assets/topics.yml) provide a reference for the selected OpenFactory release. The following table lists the explicitly named topics in the v0.6.8 processing topology.

| Topic | Cleanup policy |
| --- | --- |
| `ofa_assets` | `delete` |
| `enriched_assets_stream_topic` | `delete` |
| `docker_services_topic` | `delete` |
| `assets_types_topic` | `compact` |
| `assets_avail_topic` | `compact` |
| `asset_to_uns_map_topic` | `compact` |
| `ofa_assets_uns` | `delete` |
| `device_connector_topic` | `compact` |
| `metrics_targets_topic` | `compact` |

Maintain the intended topic configuration, including partition counts, replication factors and retention settings, in the factory repository. The SDK's YAML topic definitions may serve as a starting point for a file named `platform/infra/topics.yml`. This file is a project configuration convention; `ofa setup-kafka` does not read it or create topics from it.

Partition counts and replication factors must be selected according to the Kafka infrastructure and anticipated workload, in coordination with the Administrator. The v0.6.8 processing topology specifies one partition for `metrics_targets_topic`. Retain this topic even when the optional monitoring integration is not deployed, since `ofa setup-kafka` installs the complete topology supplied by the release. Take into account the partitioning requirements of the ksqlDB processing topology when adapting the other topics.

For the small example in this section, use one partition and one replica for each listed topic. This illustrates the deployment on a minimal Kafka installation, not a recommended production sizing or redundancy configuration.

For example, using the Kafka administration command `kafka-topics` available in the deployment environment, create the asset stream topic as follows:

```bash
kafka-topics --bootstrap-server kafka.example.com:9092 \
  --create --if-not-exists \
  --topic ofa_assets \
  --partitions 1 --replication-factor 1 \
  --config cleanup.policy=delete
```

Create the remaining topics with the corresponding names and cleanup policies from the table. Some Kafka installations provide the command as `kafka-topics.sh`. The location of the administration tools, authentication options and broker addresses depend on the infrastructure provided by the Administrator.

Inspect the topics after creation. For example:

```bash
kafka-topics --bootstrap-server kafka.example.com:9092 \
  --describe --topic ofa_assets
```

Verify the actual partition count, replication factor and cleanup policy for each topic. The `--if-not-exists` option does not modify an existing topic to match the requested settings.

```{note}
Do not delete or recreate existing topics to apply the example configuration. Changes to an operational Kafka cluster require consideration of the retained data, existing processing topology and running consumers.
```

## Deploying the ksqlDB processing topology

The processing definitions are included in the installed OpenFactory Core package. Deploy them using the OpenFactory deployment tool:

```bash
ofa setup-kafka --ksqldb-server http://ksqldb.example.com:8088
```

Use the ksqlDB endpoint established in {doc}`../configuring_openfactory`. The `--ksqldb-server` argument is required; it must identify the same ksqlDB server as the `KSQLDB_URL` setting in `.ofaenv`.

The command applies the SQL scripts provided by the installed OpenFactory release in their defined order. They establish the asset event streams, derived asset state, UNS mappings, device-to-connector associations and metrics target information. The versioned [SQL definitions](https://github.com/openfactoryio/openfactory-core/tree/v0.6.8/openfactory/resources/ksql) provide the detailed topology.

Verify that the scripts have been applied without errors. Using the ksqlDB administration interface, inspect the streams, tables and persistent queries:

```sql
SHOW STREAMS;
SHOW TABLES;
SHOW QUERIES;
```

The resulting topology includes the `ASSETS_STREAM` and `ASSETS_STREAM_UNS` streams and the `ASSETS`, `ASSETS_UNS`, `DEVICE_CONNECTOR` and `METRICS_TARGETS` tables. Check that the persistent queries are running. At this stage, the asset tables may contain no registered devices or applications.

The command is intended for establishing the topology. It is not a general mechanism for migrating an existing topology to another OpenFactory release.
