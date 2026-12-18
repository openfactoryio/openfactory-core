Administering OpenFactory
=========================

.. epigraph::

   :fas:`server` *I make sure the platform works.*

The Administrator is responsible for providing and maintaining the
infrastructure on which OpenFactory operates.

This section describes the infrastructure requirements of OpenFactory,
the services and connectivity needed for its operation, and the
information and access permissions required by the Manager.

Starting point
--------------

Familiarity with the infrastructure technologies used in the intended
deployment environment is assumed. Knowledge of OpenFactory
configuration or application programming is not required.

Familiarity with the concepts introduced in :doc:`../discover` is
recommended to understand how OpenFactory uses the underlying
infrastructure.

Scope of this guide
-------------------

This guide focuses on the infrastructure requirements and operational
considerations specific to OpenFactory.

It does not replace the installation, configuration and administration
documentation of the underlying infrastructure technologies. For
these aspects, refer to their respective official documentation.

Docker Swarm is used as the reference deployment environment.
Where infrastructure requirements differ for standalone Docker,
the corresponding alternatives are presented separately.

.. toctree::
   :maxdepth: 1

   administering/infrastructure_environment
   administering/providing_infrastructure
