OpenFactory documentation
=========================

.. note::
   This documentation is a work in progress. Documenting a project takes time.
   We are more than happy to get feedback and merge requests relating to the documentation.

.. include:: ofa_features.rst

What is OpenFactory?
--------------------

**OpenFactory is a deployment and coordination framework for the physical world.**

OpenFactory is not primarily about connecting machines. It is about making
industrial systems composable, programmable and evolvable.

It provides a common environment in which physical equipment and software
applications can interact, collaborate and evolve through continuous streams
of data, information and commands.

OpenFactory aligns conceptually with the RAMI 4.0 reference architecture, particularly in how it models assets 
and their capabilities. Its technical design choices, such as distributed deployment, service replication,
and support for both modern and legacy equipment, are driven by the need for robustness and scalability
in real-world industrial environments.

For a clear vision and guiding principles of OpenFactory, see the :doc:`OpenFactory Manifesto <MANIFESTO>`.

New to OpenFactory?
-------------------

.. grid:: 1 2 2 2
   :gutter: 2

   .. grid-item-card:: :fas:`compass` Discover OpenFactory
      :link: discover
      :link-type: doc

      Explore the vision, capabilities and fundamental concepts of OpenFactory.

   .. grid-item-card:: :fas:`rocket` Hello World
      :link: discover/hello_world
      :link-type: doc

      A first working OpenFactory system, built from scratch without physical
      equipment or application programming.

API Reference
-------------

- :doc:`Reference <api/index>`
- :ref:`genindex`

.. toctree::
   :hidden:

   discover
   about
   architecture
   guide
   api/index
