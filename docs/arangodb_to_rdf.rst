ArangoDB to RDF
---------------

ArangoRDF provides three methods to export ArangoDB Graphs to RDF format:

1. ``arangodb_graph_to_rdf`` - Export by graph name (simplest)
2. ``arangodb_collections_to_rdf`` - Export by collection names
3. ``arangodb_to_rdf`` - Export with fine-grained control via metagraph

All three methods return an ``rdflib.Graph`` object containing the RDF representation
of your ArangoDB data.

To export a selection from a query, see :ref:`aql-results-to-rdf`.


Quick Start
===========

.. code-block:: python

   from rdflib import Graph
   from arango import ArangoClient
   from arango_rdf import ArangoRDF

   db = ArangoClient().db()
   adbrdf = ArangoRDF(db)

   # Export entire graph by name
   rdf_graph = adbrdf.arangodb_graph_to_rdf("MyGraph", rdf_graph=Graph())

   # Serialize to different formats
   print(rdf_graph.serialize(format="turtle"))
   rdf_graph.serialize("output.ttl", format="turtle")
   rdf_graph.serialize("output.xml", format="xml")


Export Methods
==============

1. Export by Graph Name
~~~~~~~~~~~~~~~~~~~~~~~

The simplest approach - exports all vertex and edge collections defined in the
ArangoDB graph:

.. code-block:: python

   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       name="MyGraph",
       rdf_graph=Graph()
   )

2. Export by Collection Names
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Export specific vertex and edge collections:

.. code-block:: python

   rdf_graph = adbrdf.arangodb_collections_to_rdf(
       name="MyGraph",
       rdf_graph=Graph(),
       v_cols={"Person", "Company"},      # Vertex collections
       e_cols={"knows", "worksAt"},       # Edge collections
   )

3. Export with Metagraph
~~~~~~~~~~~~~~~~~~~~~~~~

Fine-grained control over which attributes to export from each collection:

.. code-block:: python

   rdf_graph = adbrdf.arangodb_to_rdf(
       name="MyGraph",
       rdf_graph=Graph(),
       metagraph={
           "vertexCollections": {
               "Person": {"name", "age", "email"},  # Only these attributes
               "Company": {"name", "founded"},
           },
           "edgeCollections": {
               "knows": {"since"},
               "worksAt": {"role", "startDate"},
           },
       },
       explicit_metagraph=True,  # Only include specified attributes
   )

Set ``explicit_metagraph=False`` to include all attributes while still filtering
collections:

.. code-block:: python

   rdf_graph = adbrdf.arangodb_to_rdf(
       name="MyGraph",
       rdf_graph=Graph(),
       metagraph={
           "vertexCollections": {
               "Person": set(),   # Empty set = all attributes
               "Company": set(),
           },
           "edgeCollections": {
               "knows": set(),
           },
       },
       explicit_metagraph=False,  # Include all attributes
   )


.. _aql-results-to-rdf:

Export AQL results
==================

Use the ``db`` and ``adbrdf`` objects from Quick Start. This example selects
the edge ``knows/ab`` and its two endpoints, ``people/alice`` and
``people/bob``. Replace the IDs with documents from your database.

Return one vertex or edge document per row. Each row needs ``_id`` in
``collection/key`` form and a matching ``_key``. Edges also need ``_from``
and ``_to`` pointing to vertex documents. By default, both vertices must
appear in the result. The order of the rows can vary. For edge-to-edge
references, use a graph or collection export.

Export a live cursor
~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

   from rdflib import Graph

   query = "FOR id IN @ids RETURN DOCUMENT(id)"
   bind_vars = {"ids": ["knows/ab", "people/alice", "people/bob"]}
   cursor = db.aql.execute(query, bind_vars=bind_vars)

   graph = adbrdf.arangodb_documents_to_rdf(
       "friends_export", cursor, Graph(), ignored_attributes={"type"}
   )
   graph.serialize("friends.ttl", format="turtle", encoding="utf-8")

The converter consumes the cursor once and adds statements to the supplied
graph. It uses the configured database URL and the export name
(``friends_export``) to generate URIs where it needs them. The database URL
includes the database name. A vertex without a stored RDF URI can get a
different URI if you change the server URL, database name, or export name.
Keep those values consistent when comparing or merging exports that use
generated URIs.

``ignored_attributes`` omits top-level properties while preserving document
IDs, edge endpoints, and RDF metadata.

Export downloaded JSON
~~~~~~~~~~~~~~~~~~~~~~

Save the results as a UTF-8 JSON array of the same documents. The file can
start with a UTF-8 byte order mark (BOM). If you want to create the file
from Python, run the query again to get a fresh cursor.

.. code-block:: python

   import json

   with open("results.json", "w", encoding="utf-8") as file:
       json.dump(list(db.aql.execute(query, bind_vars=bind_vars)), file)

Pass the downloaded or generated file to the JSON exporter.

.. code-block:: python

   graph = adbrdf.arangodb_json_to_rdf(
       "friends_export", "results.json", Graph(), ignored_attributes={"type"}
   )
   graph.serialize("friends.nt", format="nt", encoding="utf-8")

Both methods use the configured database to read RDF metadata. If present,
the ``Property`` collection maps property names back to their original
predicate URIs. Pass ``namespace_collection_name="Namespace"`` to load
prefixes from a collection named ``Namespace``.

The converter keeps pending edges and the default RDFLib graph in memory.
The JSON path also loads the entire input array into memory.

Handle missing edge endpoints
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Both methods accept ``on_missing_endpoint``.

- ``"error"`` (default) raises a ``ValueError`` identifying the row, edge,
  and missing vertex ID.
- ``"skip"`` exports the selected vertices and complete edges, then logs a
  warning with the number of edges skipped.
- ``"fetch"`` reads each missing vertex by its document ID from the configured
  database. It adds the vertex and its properties using the same export
  options, and raises an error if the vertex is unavailable. The lookup uses
  the database contents at export time. For example, an older JSON file may
  be exported with Bob's current name if the file omits his vertex document.

A missing or malformed ``_from`` or ``_to`` field raises an error in every
mode. If conversion fails after adding statements, retry with a fresh target
graph and, for the cursor path, a fresh cursor.

Preserve named graphs with N-Quads
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Pass an RDFLib ``Dataset`` to either exporter and serialize with
``format="nquads"``. When a row carries a named graph URI in
``_sub_graph_uri`` (the default metadata field name), the output preserves
that URI as the fourth term of the quad.

.. code-block:: python

   from rdflib import Dataset

   dataset = adbrdf.arangodb_json_to_rdf(
       "friends_export", "results.json", Dataset(), ignored_attributes={"type"}
   )
   dataset.serialize("friends.nq", format="nquads", encoding="utf-8")


How edge properties appear in RDF
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

An edge with no remaining properties is exported as a direct triple. For
example, after ignoring the edge's only property, ``type``, the relationship
can be written in Turtle as:

.. code-block:: turtle

   @base <http://localhost:8529/_db/_system/friends_export/> .

   <people#alice> <knows> <people#bob> .

If the edge also has ``since: "2020"``, ArangoRDF exports an
``rdf:Statement`` resource for the relationship and attaches ``since``
to that resource. This is called reification.

.. code-block:: turtle

   @base <http://localhost:8529/_db/_system/friends_export/> .
   @prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .

   <knows#ab> a rdf:Statement ;
       rdf:subject <people#alice> ;
       rdf:predicate <knows> ;
       rdf:object <people#bob> ;
       <since> "2020" .

A SPARQL pattern for the direct triple misses this second form. To query the
relationship and its properties, match the statement resource through
``rdf:subject``, ``rdf:predicate``, and ``rdf:object``.


Conversion Options
==================

List Conversion Mode
~~~~~~~~~~~~~~~~~~~~

Controls how ArangoDB arrays are converted to RDF:

+---------------+------------------------------------------------------------------+
| Mode          | Description                                                      |
+===============+==================================================================+
| ``static``    | Each array element becomes a separate triple (default)           |
+---------------+------------------------------------------------------------------+
| ``collection``| Uses RDF Collection structure (``rdf:first``, ``rdf:rest``)      |
+---------------+------------------------------------------------------------------+
| ``container`` | Uses RDF Container structure (``rdf:_1``, ``rdf:_2``, etc.)      |
+---------------+------------------------------------------------------------------+
| ``serialize`` | Serializes array as JSON string literal (best for round-tripping)|
+---------------+------------------------------------------------------------------+

.. code-block:: python

   # Example: Array [1, 2, 3] with different modes

   # static (default): Creates 3 separate triples
   # :subject :predicate 1 .
   # :subject :predicate 2 .
   # :subject :predicate 3 .

   # collection: RDF Collection structure
   # :subject :predicate _:b1 .
   # _:b1 rdf:first 1 ; rdf:rest _:b2 .
   # _:b2 rdf:first 2 ; rdf:rest _:b3 .
   # _:b3 rdf:first 3 ; rdf:rest rdf:nil .

   # serialize: JSON string
   # :subject :predicate "[1, 2, 3]" .

   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       "MyGraph",
       rdf_graph=Graph(),
       list_conversion_mode="collection",
   )

Dict Conversion Mode
~~~~~~~~~~~~~~~~~~~~

Controls how nested ArangoDB objects are converted to RDF:

.. list-table::
   :header-rows: 1

   * - Mode
     - Description
   * - ``static``
     - Creates BNode with properties for each key (default)
   * - ``serialize``
     - Serializes object as JSON string literal (best for round-tripping)

.. code-block:: python

   # Example: {"city": "NYC", "zip": "10001"} with different modes

   # static (default): Creates BNode structure
   # :subject :address _:b1 .
   # _:b1 :city "NYC" ; :zip "10001" .

   # serialize: JSON string
   # :subject :address "{\"city\": \"NYC\", \"zip\": \"10001\"}" .

   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       "MyGraph",
       rdf_graph=Graph(),
       dict_conversion_mode="serialize",
   )


Round-Tripping Support
======================

ArangoRDF supports round-tripping (ArangoDB → RDF → ArangoDB) with special options
to preserve ArangoDB-specific information.

Preserving Collection Names
~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use ``include_adb_v_col_statements=True`` to generate ``adb:collection`` statements:

.. code-block:: python

   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       "MyGraph",
       rdf_graph=Graph(),
       include_adb_v_col_statements=True,
   )

   # Generates statements like:
   # <http://...#doc123> <http://www.arangodb.com/collection> "Person" .

Preserving Document Keys
~~~~~~~~~~~~~~~~~~~~~~~~

Use ``include_adb_v_key_statements=True`` to preserve vertex document keys:

.. code-block:: python

   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       "MyGraph",
       rdf_graph=Graph(),
       include_adb_v_key_statements=True,
   )

   # Generates statements like:
   # <http://...#doc123> <http://www.arangodb.com/key> "doc123" .

Preserving Edge Keys
~~~~~~~~~~~~~~~~~~~~

Use ``include_adb_e_key_statements=True`` to preserve edge document keys.
Note: This imposes triple reification on all edges.

.. code-block:: python

   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       "MyGraph",
       rdf_graph=Graph(),
       include_adb_e_key_statements=True,
   )

Preserving Namespace Prefixes
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Store namespace prefixes in an ArangoDB collection for round-trip reconstruction:

.. code-block:: python

   # When exporting from ArangoDB (after a previous RDF import with PGT)
   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       "MyGraph",
       rdf_graph=Graph(),
       namespace_collection_name="Namespaces",  # Collection created during PGT import
   )


Inferring RDF Types
===================

Use ``infer_type_from_adb_v_col=True`` to generate ``rdf:type`` statements based
on the ArangoDB collection name:

.. code-block:: python

   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       "MyGraph",
       rdf_graph=Graph(),
       infer_type_from_adb_v_col=True,
   )

   # A document in the "Person" collection generates:
   # <http://...#doc123> rdf:type <http://.../Person> .


Ignoring Attributes
===================

Exclude specific attributes from the export:

.. code-block:: python

   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       "MyGraph",
       rdf_graph=Graph(),
       metagraph={
           "vertexCollections": {"Person": set()},
           "edgeCollections": {"knows": set()},
       },
       explicit_metagraph=False,
       ignored_attributes={"_internal_field", "created_at", "updated_at"},
   )

Note: ``ignored_attributes`` cannot be used when ``explicit_metagraph=True``.


Complete Example
================

.. code-block:: python

   from rdflib import Graph
   from arango import ArangoClient
   from arango_rdf import ArangoRDF

   # Connect to ArangoDB
   db = ArangoClient(hosts="http://localhost:8529").db(
       "_system", username="root", password=""
   )
   adbrdf = ArangoRDF(db)

   # Export with all options for round-tripping
   rdf_graph = adbrdf.arangodb_graph_to_rdf(
       name="MyGraph",
       rdf_graph=Graph(),
       list_conversion_mode="serialize",      # Best for round-tripping
       dict_conversion_mode="serialize",      # Best for round-tripping
       include_adb_v_col_statements=True,     # Preserve collection names
       include_adb_v_key_statements=True,     # Preserve vertex keys
   )

   # Print as Turtle
   print(rdf_graph.serialize(format="turtle"))

   # Save to file
   rdf_graph.serialize("export.ttl", format="turtle")

   # Get statistics
   print(f"Exported {len(rdf_graph)} triples")


Parameter Reference
===================

+--------------------------------+-------------------+------------------------------------------------+
| Parameter                      | Default           | Description                                    |
+================================+===================+================================================+
| ``name``                       | (required)        | ArangoDB graph name                            |
+--------------------------------+-------------------+------------------------------------------------+
| ``rdf_graph``                  | (required)        | Target rdflib Graph object                     |
+--------------------------------+-------------------+------------------------------------------------+
| ``list_conversion_mode``       | ``"static"``      | How to convert arrays                          |
+--------------------------------+-------------------+------------------------------------------------+
| ``dict_conversion_mode``       | ``"static"``      | How to convert nested objects                  |
+--------------------------------+-------------------+------------------------------------------------+
| ``infer_type_from_adb_v_col``  | ``False``         | Generate rdf:type from collection name         |
+--------------------------------+-------------------+------------------------------------------------+
| ``include_adb_v_col_statements``| ``False``        | Include adb:collection statements              |
+--------------------------------+-------------------+------------------------------------------------+
| ``include_adb_v_key_statements``| ``False``        | Include adb:key for vertices                   |
+--------------------------------+-------------------+------------------------------------------------+
| ``include_adb_e_key_statements``| ``False``        | Include adb:key for edges (uses reification)   |
+--------------------------------+-------------------+------------------------------------------------+
| ``namespace_collection_name``  | ``None``          | Collection storing namespace prefixes          |
+--------------------------------+-------------------+------------------------------------------------+
| ``ignored_attributes``         | ``None``          | Set of attributes to exclude                   |
+--------------------------------+-------------------+------------------------------------------------+

