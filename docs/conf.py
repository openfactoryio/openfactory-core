import os
import sys
sys.path.insert(0, os.path.abspath('..'))

project = 'OpenFactory'
author = 'OpenFactory contributors'
copyright = '2025, OpenFactory contributors'

extensions = [
    'sphinx.ext.autodoc',
    'sphinx_autodoc_typehints',
    'sphinx.ext.napoleon',
    'myst_parser',
    'sphinx.ext.viewcode',
    'sphinx.ext.intersphinx',
    'pydata_sphinx_theme',
    'sphinx_design',
    'sphinxcontrib.mermaid',
]

# Mermaid diagram sizing
mermaid_height = "auto"

napoleon_google_docstring = True
napoleon_numpy_docstring = False
napoleon_use_rtype = False

intersphinx_mapping = {
    'python': ('https://docs.python.org/3', None),
    'pandas': ('https://pandas.pydata.org/pandas-docs/stable/', None),
    'fsspec': ('https://filesystem-spec.readthedocs.io/en/latest/', None),
    'requests': ('https://requests.readthedocs.io/en/latest/', None),
    "fastapi": ("https://fastapi.tiangolo.com/", None),
    "flask": ("https://flask.palletsprojects.com/en/stable/", None),
    'nats': ('https://nats-io.github.io/nats.py/', None),
}

nitpick_ignore = [
    ('py:exc', 'docker.errors.APIError'),
    ('py:exc', 'docker.errors.NotFound'),
    ('py:class', 'docker.types.services.Mount'),
    ('py:exc', 'KafkaError'),
    ('py:class', 'asyncua.Client'),
    ('py:class', 'cimpl.Producer'),
    ('py:class', 'pydantic.main.BaseModel'),
    ("py:class", "pydantic.networks.IPvAnyAddress"),
    ('py:class', 'pydantic.root_model.RootModel[Dict[str, Node]]'),
    ('py:class', 'pydantic.root_model.RootModel[Dict[str, Union[Volume, NoneType]]]'),
    ('py:class', 'pydantic.root_model.RootModel[Dict[str, Optional[Volume]]]'),
    ('py:class', "pydantic.root_model.RootModel[Dict[str, Union[str, list[str]]]]"),
    ('py:exc', 'pydantic.ValidationError'), 
    ('py:class', '_asyncio.Future'),
    ('py:class', 'FieldInfo'),
    ('py:class', 'NoneType'),
    ("py:class", "httpx.Response"),
]

templates_path = ['_templates']
html_css_files = ['custom.css']
exclude_patterns = []
master_doc = "index"

html_theme = 'pydata_sphinx_theme'
html_static_path = ['_static']

html_theme_options = {
    "logo": {
        "text": "OpenFactory",
        "image_light": "ofa_logo.png",
        "image_dark": "ofa_logo.png",
    },
    "navbar_end": ["theme-switcher", "navbar-icon-links"],  # <-- enable switch button
    "icon_links": [
        {
            "name": "GitHub",
            "url": "https://github.com/openfactoryio/openfactory-core",
            "icon": "fab fa-github",
            "type": "fontawesome",
        },
    ],
    "show_prev_next": False,
    "navigation_depth": 3,
    "show_toc_level": 2,
    "use_edit_page_button": True,
}

html_context = {
    "github_user": "openfactoryio",
    "github_repo": "openfactory-core",
    "github_version": "main",
    "doc_path": "docs",
}

html_show_sourcelink = False

autodoc_default_options = {
    'members': True,                # Include all documented class/module members
    'special-members': '__init__',  # Include __init__ method in class docs
    'show-inheritance': True,       # Show base classes in class documentation
}

autodoc_type_aliases = {
    "LocalBackend": "openfactory.filelayer.local_backend.LocalBackend",
    "NFSBackend": "openfactory.filelayer.nfs_backend.NFSBackend",
    "JsonValue": "typing.Any",
    "ConfigDict": "pydantic.config.ConfigDict",
    "FieldInfo": "pydantic.fields.FieldInfo",
}

suppress_warnings = [
    "sphinx_autodoc_typehints.guarded_import",
]


def resolve_streamlit_reference(app, env, node, contnode):
    from docutils import nodes

    if (
        node.get("refdomain") == "py"
        and node.get("reftype") == "class"
        and node.get("reftarget") in (
            "streamlit.App",
            "streamlit.web.server.starlette.starlette_app.App",
        )
    ):
        return nodes.reference(
            "",
            "",
            contnode,
            refuri="https://docs.streamlit.io/develop/api-reference/server/st.app",
        )

    return None


def setup(app):
    from sphinx.domains.python import PythonDomain

    original = PythonDomain.resolve_xref

    def resolve_xref(self, env, fromdocname, builder, typ, target, node, contnode):
        # ONLY ignore builtin 'type' as OpenFactory has mutliple 'type' redefined (discriminnators and others)
        if target == "type" and typ in ("class", "obj"):
            return None
        return original(self, env, fromdocname, builder, typ, target, node, contnode)

    PythonDomain.resolve_xref = resolve_xref

    # Resolve Streamlit references not available through Intersphinx
    app.connect("missing-reference", resolve_streamlit_reference)

    app.connect("html-page-context", configure_page_navigation)


def configure_page_navigation(app, pagename, templatename, context, doctree):
    """Enable sequential navigation in selected documentation sections."""

    sequential_sections = (
        "discover/",
        "architecture/",
        "guide/",
    )

    context["theme_show_prev_next"] = pagename.startswith(
        sequential_sections
    )
