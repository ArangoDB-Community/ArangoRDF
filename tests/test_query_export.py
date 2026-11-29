import json
from pathlib import Path
from typing import Any

import pytest
from rdflib import RDF, Dataset, Graph, Literal, Namespace, URIRef

from .conftest import adbrdf, db


def test_export_vertex_rows() -> None:
    graph = Graph()
    alice = URIRef("https://example.org/people/alice")
    rows = iter(
        [
            {
                "_id": "people/alice",
                "_key": "alice",
                "_uri": str(alice),
                "name": "Alice",
            },
            {"_id": "people/bob", "_key": "bob", "name": "Bob"},
        ]
    )

    result = adbrdf.arangodb_documents_to_rdf("query_export", rows, graph)

    assert result is graph
    namespace = Namespace(dict(graph.namespaces())["query_export"])
    assert set(graph) == {
        (alice, namespace.name, Literal("Alice")),
        (namespace["people#bob"], namespace.name, Literal("Bob")),
    }


@pytest.mark.parametrize(
    "row",
    [42, {"vertex": {"_id": "people/bob", "_key": "bob"}}, {"_id": "people/bob"}],
)
def test_export_rejects_invalid_vertex_rows(row: Any) -> None:
    rows = iter([{"_id": "people/alice", "_key": "alice"}, row])

    with pytest.raises(ValueError, match=r"Row 2:.*_id.*_key"):
        adbrdf.arangodb_documents_to_rdf("query_export", rows, Graph())


@pytest.fixture
def people_and_knows() -> None:
    people = db.create_collection("people")
    people.insert({"_key": "alice", "name": "Alice"})
    people.insert({"_key": "bob", "name": "Bob"})
    people.insert({"_key": "carol", "name": "Carol"})
    knows = db.create_collection("knows", edge=True)
    knows.insert({"_key": "ab", "_from": "people/alice", "_to": "people/bob"})


def test_export_cursor_keeps_selected_vertices_and_edges(
    people_and_knows: None,
) -> None:
    cursor = db.aql.execute(
        """
        FOR id IN ["knows/ab", "people/alice", "people/bob"]
            RETURN DOCUMENT(id)
        """,
        batch_size=1,
    )
    assert cursor.batch()[0]["_id"] == "knows/ab"
    assert cursor.has_more()

    graph = Graph()
    assert adbrdf.arangodb_documents_to_rdf("query_export", cursor, graph) is graph

    namespace = Namespace(dict(graph.namespaces())["query_export"])
    alice = namespace["people#alice"]
    bob = namespace["people#bob"]
    assert set(graph) == {
        (alice, namespace.name, Literal("Alice")),
        (bob, namespace.name, Literal("Bob")),
        (alice, namespace.knows, bob),
    }


def test_export_edge_rejects_missing_endpoint(people_and_knows: None) -> None:
    cursor = db.aql.execute(
        """
        FOR id IN ["knows/ab", "people/alice"]
            RETURN DOCUMENT(id)
        """,
        batch_size=1,
    )

    with pytest.raises(ValueError, match=r"Row 1:.*_to.*people/bob"):
        adbrdf.arangodb_documents_to_rdf("query_export", cursor, Graph())


@pytest.mark.parametrize("endpoint", [{}, {"_to": None}, {"_to": "bob"}])
def test_export_edge_rejects_invalid_endpoint(endpoint: Any) -> None:
    edge = {"_id": "knows/ab", "_key": "ab", "_from": "people/alice", **endpoint}

    with pytest.raises(ValueError, match=r"Row 1:.*_to.*collection/key"):
        adbrdf.arangodb_documents_to_rdf("query_export", [edge], Graph())


def test_export_edge_uses_selected_literal_endpoint() -> None:
    rows = [
        {
            "_id": "knows/ab",
            "_key": "ab",
            "_from": "people/alice",
            "_to": "values/zero",
        },
        {"_id": "people/alice", "_key": "alice"},
        {"_id": "values/zero", "_key": "zero", "_rdftype": "Literal", "_value": 0},
    ]
    graph = adbrdf.arangodb_documents_to_rdf("query_export", rows, Graph())

    namespace = Namespace(dict(graph.namespaces())["query_export"])
    assert set(graph) == {(namespace["people#alice"], namespace.knows, Literal(0))}


@pytest.mark.parametrize(
    "keep_since", [False, True], ids=["plain-triple", "edge-with-property"]
)
def test_export_rows_ignores_selected_attributes(keep_since: bool) -> None:
    alice = {
        "_id": "people/alice",
        "_key": "alice",
        "name": "Alice",
        "type": "Person",
    }
    knows = {
        "_id": "knows/ab",
        "_key": "ab",
        "_from": "people/alice",
        "_to": "people/bob",
        "type": "Friendship",
    }
    if keep_since:
        knows["since"] = "2020"
    rows = [alice, {"_id": "people/bob", "_key": "bob"}, knows]

    graph = adbrdf.arangodb_documents_to_rdf(
        "query_export", rows, Graph(), ignored_attributes={"type"}
    )

    namespace = Namespace(dict(graph.namespaces())["query_export"])
    alice_uri = namespace["people#alice"]
    bob_uri = namespace["people#bob"]
    expected = {(alice_uri, namespace.name, Literal("Alice"))}
    if keep_since:
        edge_uri = namespace["knows#ab"]
        expected.update(
            {
                (edge_uri, RDF.type, RDF.Statement),
                (edge_uri, RDF.subject, alice_uri),
                (edge_uri, RDF.predicate, namespace.knows),
                (edge_uri, RDF.object, bob_uri),
                (edge_uri, namespace.since, Literal("2020")),
            }
        )
    else:
        expected.add((alice_uri, namespace.knows, bob_uri))

    assert set(graph) == expected
    assert alice["type"] == "Person"
    assert knows["type"] == "Friendship"


def test_export_rows_preserves_rdf_metadata() -> None:
    vocabulary = "https://example.org/customer/vocab#"
    name_uri = URIRef(f"{vocabulary}displayName")
    alice_uri = URIRef("https://example.org/people/alice")
    db.create_collection("Property").insert(
        {"_key": "name", "_label": "name", "_uri": str(name_uri)}
    )
    db.create_collection("Namespace").insert({"prefix": "customer", "uri": vocabulary})
    rows = [
        {
            "_id": "people/alice",
            "_key": "alice",
            "_uri": str(alice_uri),
            "name": "Alice",
        }
    ]

    graph = adbrdf.arangodb_documents_to_rdf(
        "query_export", rows, Graph(), namespace_collection_name="Namespace"
    )

    assert set(graph) == {(alice_uri, name_uri, Literal("Alice"))}
    assert dict(graph.namespaces())["customer"] == URIRef(vocabulary)


def test_export_json_matches_document_rows(tmp_path: Path) -> None:
    vocabulary = "https://example.org/customer/vocab#"
    db.create_collection("Namespace").insert({"prefix": "customer", "uri": vocabulary})
    rows = [
        {
            "_id": "knows/ab",
            "_key": "ab",
            "_from": "people/alice",
            "_to": "people/bob",
            "type": "Friendship",
        },
        {"_id": "people/alice", "_key": "alice", "name": "Alícia"},
        {"_id": "people/bob", "_key": "bob"},
    ]
    path = tmp_path / "results.json"
    path.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    expected = adbrdf.arangodb_documents_to_rdf(
        "query_export", rows, Graph(), ignored_attributes={"type"}
    )
    graph = Graph()

    result = adbrdf.arangodb_json_to_rdf(
        "query_export",
        path,
        graph,
        ignored_attributes={"type"},
        namespace_collection_name="Namespace",
    )

    assert result is graph
    assert set(graph) == set(expected)
    assert dict(graph.namespaces())["customer"] == URIRef(vocabulary)


@pytest.mark.parametrize(
    "contents, error",
    [
        ("[", "Invalid JSON"),
        ('{"_id":"people/alice","_key":"alice"}', "JSON array"),
    ],
    ids=["malformed-json", "top-level-object"],
)
def test_export_json_rejects_invalid_file(
    tmp_path: Path, contents: str, error: str
) -> None:
    path = tmp_path / "results.json"
    path.write_text(contents, encoding="utf-8")

    with pytest.raises(ValueError, match=error) as exc_info:
        adbrdf.arangodb_json_to_rdf("query_export", path, Graph())

    assert path.name in str(exc_info.value)


@pytest.mark.parametrize(
    "extension, rdf_format", [("ttl", "turtle"), ("nt", "nt"), ("nq", "nquads")]
)
def test_aql_export_example_round_trip(
    tmp_path: Path, people_and_knows: None, extension: str, rdf_format: str
) -> None:
    context = URIRef("https://example.org/graphs/friends")
    db.collection("knows").update({"_key": "ab", "_sub_graph_uri": str(context)})
    query = "FOR id IN @ids RETURN DOCUMENT(id)"
    bind_vars = {"ids": ["knows/ab", "people/alice", "people/bob"]}
    cursor = db.aql.execute(query, bind_vars=bind_vars, batch_size=1)
    rows = list(db.aql.execute(query, bind_vars=bind_vars))
    json_path = tmp_path / "results.json"
    json_path.write_text(json.dumps(rows), encoding="utf-8")

    graph_type = Dataset if rdf_format == "nquads" else Graph
    from_cursor = adbrdf.arangodb_documents_to_rdf("query_export", cursor, graph_type())
    from_file = adbrdf.arangodb_json_to_rdf("query_export", json_path, graph_type())

    namespace = Namespace(dict(from_cursor.namespaces())["query_export"])
    alice = namespace["people#alice"]
    bob = namespace["people#bob"]
    relationship = (alice, namespace.knows, bob)
    expected = {
        (alice, namespace.name, Literal("Alice")),
        (bob, namespace.name, Literal("Bob")),
        relationship,
    }

    for source, graph in (("cursor", from_cursor), ("json", from_file)):
        path = tmp_path / f"{source}.{extension}"
        graph.serialize(destination=str(path), format=rdf_format, encoding="utf-8")
        parsed = graph_type()
        parsed.parse(source=str(path), format=rdf_format)

        if isinstance(parsed, Dataset):
            quads = parsed.quads((None, None, None, None))
            assert {
                (subject, predicate, obj) for subject, predicate, obj, _ in quads
            } == expected
            assert set(parsed.graph(context)) == {relationship}
        else:
            assert set(parsed) == expected
