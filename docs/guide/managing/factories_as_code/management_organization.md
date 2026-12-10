# 2.2. Organizing the management of a factory

An industrial factory may be managed by several people. Although individual Managers may be responsible for different equipment, applications or parts of the factory, they all contribute to the management of the same OpenFactory system.

The configuration of the factory must therefore be maintained independently of the individuals responsible for it. Maintaining separate, independently evolving sets of configuration files would make it difficult to establish a consistent description of the factory.

## A common factory description

A factory repository provides a common place to maintain the configuration files that describe the factory. It constitutes the authoritative description of the intended configuration of the OpenFactory system.

```{figure} images/common_factory_repository.svg
:alt: Three Managers maintain a common factory repository containing OpenFactory configuration, the Unified Namespace schema, and runtime, connector, device and application definitions. Deployment tools apply these definitions to the running OpenFactory system.
:width: 540px
:align: center

Several Managers maintaining a common description of a factory.
```

The repository contains the factory-specific configuration and deployment definitions, not the implementation of OpenFactory or its individual software components. Sensitive values, such as credentials, can be managed separately.

```{admonition} One factory, one authoritative description
:class: note

{fas}`code-branch` The configuration files belong to the factory, not to an individual Manager. This applies to the OpenFactory configuration itself as well as to the definitions of runtime components, connectors, devices and applications.
```

## An example management organization

Different organizations may adopt different approaches to managing a factory collectively. One possible approach is to use a common Git repository hosted on a platform such as GitHub.

In this organization:

- Each Manager has an individual user account and the appropriate access permissions to the factory's working environment and repository.
- The Managers maintain a common factory repository. Its main branch contains the agreed factory description.
- Each Manager works with a working copy of this repository, rather than maintaining an independent set of factory configuration files.
- Changes to the common description are reviewed and changes to the running factory are coordinated among the Managers.

Having several working copies does not imply having several authoritative factory descriptions. The common repository provides the reference from which the working copies are maintained.

## An example workflow for modifying the factory

Established software engineering practices can be used to coordinate changes to the factory description. For example, the integration of a new machine or the modification of an application configuration could follow the following workflow:

1. **Propose a change.** A Manager identifies a need and creates an issue in the factory repository. The issue describes the proposed change and its purpose. Requests from other factory stakeholders can also be recorded as issues.
2. **Prepare the change.** The Manager responsible for the issue creates a branch from the current main branch and modifies the relevant configuration files in a working copy of the repository. Where appropriate, the changes can be tested in the OpenFactory SDK sandbox or a suitable test environment.
3. **Submit a pull request.** The Manager submits a pull request against the main branch, referring to the issue and describing the changes, their expected effects and any relevant test results.
4. **Review and approve.** Other Managers review the proposed changes, considering their effects on the factory and its operation. The author addresses any necessary corrections. After approval, a Manager authorized to merge changes merges the pull request into the main branch.
5. **Apply the change.** A designated Manager uses the agreed repository revision and the appropriate deployment tools to apply the change to the factory at a coordinated time. The resulting deployment is verified and the applied revision and outcome can be recorded in the associated issue.

The review and deployment arrangements depend on the organization responsible for the factory and the nature of the proposed change. In particular, changes that may affect ongoing production require appropriate coordination with factory operations.

Merging a pull request changes the common factory description. It does not, by itself, change the running OpenFactory system. In this example, deployment is a separate, explicit operation.

## The reference organization used in this guide

Throughout this guide, a common version-controlled factory repository and individual Managers working with copies of that repository are assumed. For Docker Swarm, the working copies are maintained on the designated Swarm manager node; for standalone Docker, they are maintained on the Docker host.

This is an example of how factory management can be organized, not a requirement imposed by OpenFactory. Other arrangements may be adopted while maintaining a common authoritative description of the factory.

More advanced management workflows may incorporate continuous integration and continuous deployment (CI/CD) pipelines to automate the validation of factory definitions and the deployment of approved changes. The example presented here uses manual deployment operations.

The following section introduces the preparation of the Manager's working environment.
