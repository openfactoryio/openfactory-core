2. Providing the infrastructure
================================

The infrastructure services used by OpenFactory can be provisioned and
deployed independently of one another and of the OpenFactory execution
environment. Depending on the needs of the factory, these services may
run directly on physical or virtual machines, as Docker Compose projects,
as Docker Swarm services or on existing dedicated infrastructure.
They may share the infrastructure hosting the OpenFactory components
or operate on separate infrastructure, including separate clusters.

OpenFactory does not prescribe a common deployment mechanism or
physical placement for these services. The Administrator selects an
appropriate arrangement, respecting the functional dependencies,
connectivity and operational requirements of each service.

This chapter describes what the infrastructure must provide for
OpenFactory, how its readiness can be assessed, and what information
and access must be provided to the Manager. For installation,
configuration and administration of the infrastructure products
themselves, refer to their official documentation.

Deployment of the OpenFactory runtime on this infrastructure is
covered in :doc:`/guide/managing/factories_as_code/deploying_runtime`.

.. toctree::
   :maxdepth: 1

   providing_infrastructure/docker
   providing_infrastructure/kafka_ksqldb
   providing_infrastructure/nats
   providing_infrastructure/traefik
   providing_infrastructure/prometheus
   providing_infrastructure/networking_storage
   providing_infrastructure/access_permissions
   providing_infrastructure/working_environment
   providing_infrastructure/infrastructure_readiness
