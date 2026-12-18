# 2.7. Organizing the factory repository

The factory repository introduced in {doc}`management_organization` contains the common description of the factory, including the definitions needed to establish its OpenFactory runtime. A useful organization distinguishes the platform on which the factory operates from the logical description of the factory itself.

The logical description can reflect the structure established by the Unified Namespace in {doc}`unified_namespace`.

Rather than grouping all devices in one directory and all applications in another, definitions belonging to the same production area or line can be maintained together. Applications serving an entire production area or the entire factory can be maintained at the corresponding level of the hierarchy.

## An example repository structure

Consider the factory introduced in the previous section, with machining and assembly areas:

```text
my-factory-project/
├── README.md
├── .gitignore
├── .ofaenv
├── platform/
│   └── infra/
└── my-factory/
    ├── uns.yml
    ├── app_quality-overview.yml
    ├── machining/
    │   ├── app_area-summary.yml
    │   ├── line-1/
    │   │   ├── dev_machine-01.yml
    │   │   ├── dev_machine-02.yml
    │   │   └── app_line-monitor.yml
    │   └── line-2/
    │       └── dev_machine-03.yml
    └── assembly/
        └── line-1/
            └── dev_assembly-machine.yml
```

The project root is the working directory established in {doc}`configuring_openfactory`. It contains the OpenFactory configuration and project documentation. The `platform/` directory contains the definitions and other files needed to establish and manage the platform, while `my-factory/` contains the UNS schema and the definitions of factory-specific devices and applications. The `my-factory/` directory takes its name from the fixed `factory` value in the UNS schema.

The tree illustrates how the repository may evolve as the factory is described. It is not necessary to create all these files at this stage. The initial project structure is prepared below, and deployment definitions are added progressively in the following sections.

| File or directory | Purpose |
| --- | --- |
| `README.md` | Documents the factory project, its OpenFactory release and any factory-specific deployment procedures. |
| `.gitignore` | Identifies local files that should not be tracked by Git. |
| `.ofaenv` | Contains the factory-specific OpenFactory configuration introduced in {doc}`configuring_openfactory`. |
| `platform/` | Groups files related to the deployment and management of the platform. |
| `platform/infra/` | Contains OpenFactory runtime configuration and deployment definitions, regardless of their deployment mechanism. |
| `my-factory/` | Contains the UNS schema and the device and application definitions organized according to the UNS hierarchy. |
| `my-factory/uns.yml` | Defines the Unified Namespace schema of the factory. |
| `my-factory/app_quality-overview.yml` | Defines an application operating at the factory level. |
| `my-factory/machining/`, `my-factory/assembly/` | Contain definitions associated with the respective production areas and their lines. |

The area-wide production summary is located directly in `my-factory/machining/`, while the line monitoring application is maintained alongside the equipment of `my-factory/machining/line-1/`. In this example, the directory path and the asset name represented by the filename together reflect the asset UNS identifier. For instance, `my-factory/machining/line-1/dev_machine-01.yml` corresponds to the asset `my-factory/machining/line-1/machine-01`.

The `.ofaenv` file at the project root identifies the location of the UNS schema:

```bash
OPENFACTORY_UNS_SCHEMA=my-factory/uns.yml
```

This is an example organization, not a directory structure imposed by OpenFactory. The same organization can be used for Docker Swarm and standalone Docker. The following sections use it as a reference.

## Organizing the platform definitions

The `platform/infra/` directory contains the configuration and deployment definitions used to establish the OpenFactory runtime, including the Kafka topic configuration, the Asset Router and the Asset Forwarders. These components support the factory as a whole rather than a particular production area or line. Their configuration and deployment procedures are introduced in the next section.

Additional components, such as the Metrics Registry, can be added when required.

Depending on the infrastructure and management needs of a particular factory, the `platform/` directory may also contain other directories. For example:

| Optional directory | Example contents |
| --- | --- |
| `platform/connectors/` | Deployment definitions of shared connector services, such as OPC UA coordinators and gateways. |
| `platform/docker/` | Deployment definitions and configuration files for supporting infrastructure services managed directly through Docker, such as Prometheus. |
| `platform/scripts/` | Scripts maintained by the management team to facilitate recurring platform deployment, infrastructure checks or maintenance operations. |

These directories are neither required by OpenFactory nor needed at this stage of the example. Create them only when there are corresponding files to maintain.

The organization of platform files does not change the responsibilities of the Administrator and Manager established in {doc}`../framework/deployment_environment`. For example, a Docker service definition for Prometheus may be maintained in the project repository if this is consistent with the agreed management organization of the factory.

Keeping the platform definitions separate from the logical factory description also makes it possible to select factory-specific definitions for deployment without selecting the OpenFactory runtime definitions.

## Benefits of a local organization

Organizing the definitions according to the logical structure of the factory offers several advantages:

- Equipment and applications belonging to the same production line can be located and maintained together.
- The scope of a proposed change is easier to understand during a review of the factory repository.
- Factory-wide and area-wide applications can be located at their corresponding levels of the hierarchy.
- The UNS provides a consistent reference for locating the definition of an asset.
- A group of devices or applications can be selected for deployment by specifying the corresponding directory.

The repository hierarchy remains a convention of the factory project. The UNS identity of an asset is determined by its definition and the UNS schema, not by the location of the YAML file.

## Naming the deployment files

OpenFactory deployment commands accept either an individual configuration file or a directory. When a directory is specified, OpenFactory searches recursively within that directory for files matching the corresponding naming pattern.

| Configuration file | Naming pattern for directory-based deployment | Example |
| --- | --- | --- |
| Device definition | `dev_*.yml` | `dev_machine-01.yml` |
| Application definition | `app_*.yml` | `app_line-monitor.yml` |

These naming patterns allow device and application definitions to coexist in the same directory while remaining independently selectable by the deployment tool. Use these conventions when organizing files for directory-based deployment. When an individual file is specified explicitly, the corresponding filename pattern is not required.

Other configuration files, such as the UNS schema and Docker Compose definitions, need not follow these patterns. In particular, `my-factory/uns.yml` is not selected by either deployment command. Do not use these prefixes for files that are not intended to be processed by the corresponding OpenFactory deployment command.

## Selecting a part of the factory for deployment

Execute the deployment commands from the root of the factory project, the directory containing `.ofaenv`. The paths in the following examples are relative to this directory.

The following commands illustrate the benefits of this repository organization. They are not intended to be executed at this stage: the required runtime and connectors must first be operational, and the corresponding device and application definitions must be prepared.

An individual machine can be deployed using:

```bash
ofa device up my-factory/machining/line-1/dev_machine-01.yml
```

To deploy all devices defined for the first machining line, specify its directory instead:

```bash
ofa device up my-factory/machining/line-1
```

This selects the device definition files within that directory and its subdirectories. It does not deploy the monitoring application located alongside the device definitions.

The applications of the same line can be deployed with:

```bash
ofa apps up my-factory/machining/line-1
```

The scope can also be extended to the entire machining area:

```bash
ofa device up my-factory/machining
```

This selects device definitions in both machining lines, without selecting devices in the assembly area.

To select device definitions across the entire factory, use:

```bash
ofa device up my-factory
```

The same directory-based selection applies to application definitions. Selecting `my-factory/` rather than the project root excludes the OpenFactory runtime definitions maintained under `platform/`. Directory-based deployment selects the matching files; it does not determine a deployment order based on component dependencies.

Before applying a directory-based deployment, use the `--dry-run` option to inspect the files that would be selected:

```bash
ofa device up my-factory/machining/line-1 --dry-run
ofa apps up my-factory/machining/line-1 --dry-run
```

The dry run lists the selected files without performing the deployment. It does not validate their contents or verify that the deployment will succeed.

```{admonition} Deployment scope
:class: note

{fas}`folder-tree` Directory-based deployment selects configuration files, not assets by their UNS identifiers. The organization of the repository makes it possible to select a meaningful part of the factory, while the Manager remains responsible for its deployment prerequisites and the coordination of deployment operations.
```

## Preparing the project structure

From the root of the factory project, prepare the directory for the OpenFactory runtime definitions:

```bash
mkdir -p platform/infra
```

The `.ofaenv` and `my-factory/uns.yml` files have already been introduced in the preceding sections. Create a `README.md` file to document the factory project. The production area and line directories, along with their deployment definitions, can be added progressively as the factory is described. The optional platform directories are created only if needed. Git does not track empty directories.

If you initialized a new local repository in {doc}`configuring_openfactory`, record the initial factory description. First stage and inspect the files:

```bash
git add README.md .gitignore .ofaenv my-factory/uns.yml
git diff --cached
```

Review the staged files carefully and ensure they contain no credentials or other sensitive values. Then create the initial commit, using your configured Git identity:

```bash
git commit -m "Initialize factory project"
```

As additional deployment definitions are introduced in the following sections, maintain them in the factory repository according to the management workflow described in {doc}`management_organization`.

## Adapting the structure to the factory

The repository organization can evolve according to the size, logical organization and management needs of the factory. Factory-wide applications do not need to be assigned to a particular production line merely to follow the UNS hierarchy.

The important aspect is that the Managers maintain a common authoritative description, as established in {doc}`management_organization`, and use a consistent organization that makes the definitions easy to locate and operate on.

```{note}
The repository contains the factory definitions, rather than the source code of OpenFactory components or the operational data generated by the factory. Do not commit credentials or other sensitive values. Use `.gitignore` to exclude local files that do not belong in the common factory description, but do not rely on it to protect information that has already been committed.
```

The next section introduces the deployment definitions of the OpenFactory runtime and explains how to deploy and verify it before integrating equipment and deploying factory-specific applications.
