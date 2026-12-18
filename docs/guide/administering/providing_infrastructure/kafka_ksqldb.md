# 2.2. Kafka and ksqlDB

Kafka provides the persistent event streams used by OpenFactory. ksqlDB executes the processing topology that derives queryable asset state and other runtime information from these streams.

The Administrator provides operational Kafka and ksqlDB services. The Manager defines the OpenFactory topics and deploys the processing topology into these services, as described in {doc}`/guide/managing/factories_as_code/deploying_runtime/streaming_foundation`.

## Kafka

Kafka must be accessible both from the OpenFactory execution environment and from the Manager's working environment where Kafka administration or client operations are performed. The ksqlDB service must also be able to access Kafka.

Provide a set of bootstrap broker addresses, expressed as hostname or IP address and port. These addresses are used by the Manager to configure `KAFKA_BROKER`.

```{note}
Kafka clients initially connect using the bootstrap addresses and subsequently obtain broker addresses from the cluster. The addresses advertised by Kafka must therefore be reachable and resolvable from their respective client environments. A successful connection to a bootstrap address alone does not establish that Kafka is usable.
```

Agree with the Manager on partitioning, replication, retention and cleanup policies for the OpenFactory topics. Replication factors must be compatible with the provided broker infrastructure, and partition counts must respect the requirements of the processing topology.

The required topics are determined by the selected OpenFactory release. Their definitions belong to the factory configuration, not to the generic Kafka installation. Topic creation and configuration changes may be performed by the Manager directly or through the agreed Kafka administration procedures.

The Administrator establishes the storage capacity, redundancy, data protection and access policies for the workload. These should reflect Kafka's role as the persistent source of OpenFactory events.

## ksqlDB

Provide an operational ksqlDB service configured to process data in the Kafka cluster used by OpenFactory. Its HTTP API must be reachable from the Manager's working environment and the OpenFactory components that access it.

The corresponding endpoint is used to configure `KSQLDB_URL`.

The service must have resources and permissions to execute the OpenFactory processing topology, including persistent queries and access to their input, output and internal Kafka topics. Take persistent query workloads and recovery requirements into account when planning data retention and service capacity.

The Administrator does not need to deploy the OpenFactory SQL definitions when providing ksqlDB. The Manager performs that operation using the definitions of the selected OpenFactory release.

## Readiness and handover

Verify that Kafka clients can obtain cluster metadata and use the intended broker endpoints from the relevant network environments. Verify that the ksqlDB API is accessible and that ksqlDB can communicate with the intended Kafka cluster.

Provide the Manager with:

- Kafka bootstrap addresses and the ksqlDB API URL.
- The agreed authentication and authorization arrangements, compatible with the OpenFactory release.
- The supported topic configuration and resource constraints, including partitioning, retention and replication policies.
- Any required procedure for topic creation and execution of the OpenFactory SQL definitions.

These checks establish the availability of the streaming infrastructure. Verification of the OpenFactory topics, streams, tables and persistent queries takes place after the Manager has established the streaming foundation.

## Official documentation

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [ksqlDB documentation](https://docs.confluent.io/platform/current/ksqldb/overview.html)
- [ksqlDB server configuration](https://docs.confluent.io/platform/current/ksqldb/operate-and-deploy/installation/server-config.html)
