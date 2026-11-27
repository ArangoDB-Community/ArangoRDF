from typing import Any

import pytest
from rdflib import Graph, Literal, Namespace, URIRef

from .conftest import adbrdf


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
