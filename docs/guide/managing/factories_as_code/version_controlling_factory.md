# 2.11. Version-controlling the factory

The preceding sections established the description of a factory, from the configuration of OpenFactory and its runtime to the integration of equipment and the deployment of applications. As the factory evolves, this description evolves with it.

Version control makes it possible to maintain the history of the factory description, understand changes and identify the configuration corresponding to a particular stage of the factory's development.

## Maintaining the factory repository

The common Git repository introduced in {doc}`management_organization` contains the files needed to describe the factory. Maintain the following information in this repository:

- The factory-specific OpenFactory configuration (`.ofaenv`), excluding sensitive values.
- The Unified Namespace schema and the definitions of runtime components, connectors, devices and applications.
- Any factory-specific deployment scripts and supporting configuration files maintained by the Managers.
- The documentation of the factory project, including the OpenFactory release used and any deployment prerequisites or procedures specific to the factory.

Record the intended releases of the deployed components through their image references and configuration. The OpenFactory platform components must use compatible releases, as explained in {doc}`../framework/openfactory_versions`.

The repository does not contain the operational data of the factory. It also does not replace backups of the infrastructure or its persistent data.

```{note}
Keep passwords, private keys, access tokens and other sensitive information outside the version-controlled description. Use `.gitignore` to exclude local files that should not be tracked. Adding a file to `.gitignore` does not remove information already committed to Git.
```

## Recording changes to the factory

Before preparing the change, ensure that the configuration and deployment definitions established in the preceding sections have been recorded in the factory repository and that the working copy corresponds to the agreed factory description.

```bash
git status
```

Consider the addition of a second machine to the first machining line. Following the repository organization established in {doc}`factory_repository`, describe the machine in `my-factory/machining/line-1/dev_machine-02.yml`.

Prepare this change in a working copy of the factory repository, following the review and approval workflow described in {doc}`management_organization`.

Before committing the change, inspect the working copy:

```bash
git status
git diff
```

The status identifies new and modified files; the diff shows changes to tracked files that have not yet been staged. Review new files as well. To record the new device definition on the working branch:

```bash
git add my-factory/machining/line-1/dev_machine-02.yml
git diff --cached
git commit -m "Describe the second machine on machining line 1"
```

The commit records a change to the factory description. After review and approval, apply the agreed change to the running factory using the deployment procedure introduced in {doc}`integrating_devices`.

```bash
ofa device up my-factory/machining/line-1/dev_machine-02.yml
```

Verify the integration of the new machine using its asset UUID. Record the deployed repository revision and the result of the verification, for example in the issue associated with the change. The revision of the current Git checkout can be obtained with:

```bash
git rev-parse HEAD
```

Use the agreed revision and ensure that the working copy and relevant deployment configuration correspond to it before applying the change.

## The factory description and the running factory

The repository describes the intended configuration of the factory. The running OpenFactory system reflects the deployment operations that have actually been performed.

```{mermaid}
flowchart LR
    Repo[Agreed factory description] -->|Deployment| Factory[Running factory]
    Factory -->|Verification| Record[Deployment record]
```

Merging a change into the repository does not automatically apply it to the running factory. Similarly, checking out an earlier revision does not automatically restore an earlier deployment. Any required reversal must be planned and applied using the appropriate deployment procedures, taking into account the effects on the running system and its data.

Version control provides the history of the intended configuration; deployment and verification establish what is actually in operation.

## Factories as Code in practice

The factory description is not a one-time installation document. It is maintained throughout the life of the factory, as equipment is integrated, applications are introduced and the deployment evolves.

By maintaining a common, version-controlled description and applying its changes through coordinated deployment operations, the Managers can treat the digital system of the factory as an evolving software project.
