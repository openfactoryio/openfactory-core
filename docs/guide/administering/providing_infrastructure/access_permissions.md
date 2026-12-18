# 2.7. Access and permissions

The Administrator establishes the access arrangements under which the Manager deploys and operates the OpenFactory system. The deployed components also require access to the infrastructure interfaces they use.

## Access for the Manager

The Manager needs an authorized account in the working environment and access to the Docker management interface required for the selected deployment platform.

The Manager also needs to be able to establish the streaming foundation, including the required Kafka topic configuration and ksqlDB processing topology. In an environment where these operations are restricted, agree on the procedure through which configuration requests will be applied.

The permissions required for these operations do not imply unrestricted administration of every infrastructure service.

## Access for deployed components

Authorize access according to the role of each component:

- Access to Kafka topics and consumer groups and to the ksqlDB interfaces required by the runtime and applications.
- NATS publication and subscription access as required by the fan-out layer and its consumers.
- Device and storage access according to the requirements of each connector or application.
- Access to application image repositories and the applicable supporting service endpoints.

The authentication and transport security mechanisms selected for these services must be compatible with the clients of the intended OpenFactory release. The fact that an infrastructure product supports a particular authentication mechanism does not establish that OpenFactory supports that mechanism.

Coordinate the provision and renewal of credentials with the Manager and the Application Developers where necessary. Keep sensitive information outside version-controlled factory definitions, using the agreed credential management mechanisms.

## Docker API access

Docker daemon access is a privileged capability. The Manager requires it for deployment operations, but ordinary OpenFactory applications do not need it merely because they execute as Docker containers.

Grant Docker API access only where needed for a specific operation or integration. Native Traefik label discovery and native Prometheus Swarm discovery, when selected, are examples of integrations that require access to Docker metadata. Their access should be explicitly considered and restricted to the necessary interfaces and operations.

Do not expose the Docker API to other networks or components for convenience. A read-only filesystem mount of the Docker socket does not by itself restrict API operations. Refer to the official [Docker Engine security documentation](https://docs.docker.com/engine/security/) and [Docker daemon access protection documentation](https://docs.docker.com/engine/security/protect-access/) for the applicable security considerations.

## Readiness and handover

Provide the Manager with the authorized operations, account and service access information, the procedures for obtaining credentials and approvals, and any restrictions affecting deployment.

Verify access with the intended identities rather than with a more privileged test account. Where the capabilities of a selected OpenFactory release do not meet the infrastructure's access policy, resolve the incompatibility before deployment.
