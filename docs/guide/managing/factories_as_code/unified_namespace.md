# 2.6. Defining the Unified Namespace

Before describing the individual devices and applications of a factory, it is useful to establish how they are logically organized. In OpenFactory, this organization is expressed through the Unified Namespace (UNS).

As introduced in {doc}`/discover/how_it_works`, the UNS provides a common structure for identifying assets and their attributes in the context of the factory.

The Manager defines this structure according to the needs and organization of the factory. The resulting UNS schema is maintained as part of the common factory description introduced in {doc}`management_organization`.

## Organizing the factory logically

Consider a factory with two production areas, machining and assembly. Each area contains production lines, which in turn contain equipment and applications.

```{mermaid}
flowchart TB
    Factory[my-factory]
    Machining[machining]
    Assembly[assembly]
    Factory --> Machining
    Factory --> Assembly
    Machining --> M1[line-1]
    Machining --> M2[line-2]
    Assembly --> A1[line-1]
    M1 --> Machine[machine-01]
    M1 --> Monitor[line-monitor]
    Machining --> Summary[area-summary]
    Factory --> Quality[quality-overview]
```

The figure illustrates one possible logical organization. A machine and a monitoring application can belong to the same production line, while an area-wide application or a factory-wide application can be associated with a higher level of the hierarchy.

The UNS describes the logical context of assets, not the location of their software components on Docker hosts or the virtual networks to which they are connected.

## The UNS schema

OpenFactory describes the structure of the Unified Namespace through a YAML schema. The schema defines the levels of the hierarchy, the values permitted at each level and the template used to construct namespace paths.

From the root of the factory project established in {doc}`configuring_openfactory`, create a directory named after the factory in this example:

```bash
mkdir -p my-factory
```

Create the file `my-factory/uns.yml` with the following content:

```yaml
namespace_structure:
  - factory: my-factory
  - area: [machining, assembly]
  - line: ANY
  - asset: ANY
  - attribute: ANY

uns_template: "factory/area/line/asset/attribute"
```

The `namespace_structure` entry defines the available levels in their hierarchical order. Each level is described by a name and a constraint on its possible values.

| Constraint | Meaning | Example |
| --- | --- | --- |
| A fixed value | The value is supplied by the schema. | `factory: my-factory` |
| A list of values | When specified, the value must be one of the listed values. | `area: [machining, assembly]` |
| `ANY` | The value is not restricted to a predefined list by the schema. | `line: ANY` |

The `uns_template` entry defines the sequence of levels and the separator used to construct the namespace paths. In this example, `/` separates the levels.

The template refers to levels defined in `namespace_structure` in the same order and ends with `attribute`. Include the `asset` level immediately before `attribute` to identify the assets within the hierarchy.

The `my-factory/` directory takes its name from the fixed `factory` value in the schema. The schema is maintained in this directory alongside the asset definitions, as illustrated in {doc}`factory_repository`. This directory organization is a convention of the example factory project, not a requirement imposed by OpenFactory.

The example uses `factory`, `area` and `line` to reflect the organization of this particular factory. Other factories may use different levels, for example sites, work centers or stations. OpenFactory does not impose the production hierarchy shown here.

## Associating assets with the namespace

The schema establishes the rules of the namespace. The individual device and application definitions identify where each asset belongs within that namespace.

For example, the following excerpt from an asset definition associates a machine with the first machining line:

```yaml
uuid: MACHINE-001
uns:
  area: machining
  line: line-1
  asset: machine-01
```

The fixed `factory` value is supplied by the schema. OpenFactory generates the following logical identifier (`UNS_ID`) for the asset:

```text
my-factory/machining/line-1/machine-01
```

The `uns` block is part of the device or application definition. The excerpt above illustrates only the entries relevant to the namespace. Complete deployment definition examples are introduced in {doc}`integrating_devices` and {doc}`deploying_applications`.

When `asset` is not specified, OpenFactory uses the asset's UUID as the value of this level.

### Assets at different levels

Not every asset needs to belong to the deepest level of the hierarchy. With the example schema, assets can also be associated directly with an area or with the entire factory.

| Asset | Example UNS identifier |
| --- | --- |
| Machine on a machining line | `my-factory/machining/line-1/machine-01` |
| Monitoring application for the same line | `my-factory/machining/line-1/line-monitor` |
| Production summary for the machining area | `my-factory/machining/area-summary` |
| Factory-wide quality application | `my-factory/quality-overview` |

For an area-wide application, specify the `area` and omit `line`. For a factory-wide application, omit both `area` and `line`. The asset name can be supplied explicitly or derived from its UUID.

When specifying intermediate levels, preserve their hierarchical order without gaps. For example, specifying a line without specifying an area is not valid with this schema.

This flexibility also allows supporting OpenFactory applications to be represented without assigning them to a particular production line.

## Asset identity and logical context

The asset UUID and the UNS identifier serve different purposes. The UUID identifies an asset, while its UNS identifier describes its logical role or position in the factory.

For example, equipment identified by `MACHINE-001` may occupy the role `my-factory/machining/line-1/machine-01`. If this equipment is replaced, the replacement can be assigned the same logical role with its own UUID. Applications using the logical identifier can continue to refer to that role, provided the required attributes and methods remain compatible and the mapping is updated appropriately.

The `attribute` level represents the information associated with an asset. For instance, `status` is an attribute of `my-factory/machining/line-1/machine-01`. The generated asset UNS identifier itself does not include the attribute name.

```{admonition} A common logical organization
:class: note

{fas}`sitemap` The Unified Namespace provides a common logical organization for the physical equipment and applications of a factory, independently of their deployment locations.
```

## Using the schema in OpenFactory

The `OPENFACTORY_UNS_SCHEMA` setting in `.ofaenv`, introduced in {doc}`configuring_openfactory`, identifies the schema file:

```bash
OPENFACTORY_UNS_SCHEMA=my-factory/uns.yml
```

Execute the OpenFactory deployment commands from the root of the factory project so that the configuration and the relative schema path refer to the intended files.

OpenFactory loads the schema and validates the UNS information when reading device and application definitions for deployment. The schema must therefore be available before deploying these components, including the OpenFactory runtime components deployed as applications.

Maintain the schema in the common factory repository. Changes to the hierarchy or naming conventions may affect existing asset identifiers and applications that refer to them, so their impact needs to be considered as part of the collaborative management workflow.

The same schema mechanisms apply to Docker Swarm, standalone Docker and the SDK sandbox.

## From the namespace to the factory repository

The UNS provides a useful reference when organizing the configuration files of the factory. For example, the definitions of equipment and applications belonging to the first machining line can be grouped together or placed in corresponding directories.

Not all definitions need to follow the UNS hierarchy. Runtime components, shared connectors and factory-wide applications can be organized according to their scope and purpose.

The directory structure is a convention of the factory project; OpenFactory determines the logical identity of each asset from its definition and the UNS schema, not from the directory in which the definition is stored.

The next section introduces a possible organization of the factory repository based on these principles.
