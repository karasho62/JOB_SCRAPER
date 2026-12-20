"""Exact-input ONNX reuse must never hide a document sync or a real inference error."""

from copy import deepcopy
from types import SimpleNamespace

import pytest

from app.config import settings
from app.search import indexed_vectors
from app.search.embedding_contract import MEILISEARCH_EMBEDDER_NAME as NAME
from app.search.meilisearch_service import MeilisearchSyncService, OnnxEmbeddingProvider
from app.utils.run_metrics import capture_totals


def _docs(size=3):
    return [
        dict(id=f"external{i}", db_id=f"db{i}", title=f"Developer {i}", company_name="甲",
             governed_skills=["Python"], description="職位描述", location="HK")
        for i in range(size)
    ]


def _indexed(doc):
    return SimpleNamespace(
        db_id=doc["db_id"], id=doc["id"],
        onnx_vector_signature=doc[indexed_vectors.SIGNATURE],
        _vectors={NAME: {"regenerate": False, "embeddings": [doc["_vectors"][NAME]]}},
    )


@pytest.fixture()
def reuse(monkeypatch):
    monkeypatch.setattr(settings, "onnx_reuse_indexed_vectors", True)
    calls, requests, existing = [], [], []
    provider = OnnxEmbeddingProvider(dimensions=2, batch_size=2)

    def fetch(params):
        assert params["retrieveVectors"] and params["limit"] <= 64
        assert "description" not in params["fields"]
        requests.append(params)
        return SimpleNamespace(results=list(reversed(existing)))

    def compute(texts):
        calls.append(texts)
        return [[0.6, 0.8] for _ in texts]

    monkeypatch.setattr(provider, "index_profile", lambda: b"profile")
    monkeypatch.setattr(provider, "embed_texts", compute)
    service = MeilisearchSyncService(vector_provider=provider)
    index = SimpleNamespace(get_documents=fetch)
    service._vector_reader = index
    return service, provider, calls, requests, existing


def test_profile_depends_on_model_tokenizer_and_settings(tmp_path, monkeypatch):
    tokenizer, model = tmp_path / "tokenizer", tmp_path / "model"
    tokenizer.write_bytes(b"v1")
    model.write_bytes(b"v1")
    monkeypatch.setattr(indexed_vectors, "version", lambda name: "1.0")

    def key(length=128):
        return indexed_vectors.profile_key(
            str(tokenizer), str(model), dimensions=384, name="same", max_length=length, batch_size=32,
        )

    identities = {key(), key(127)}
    tokenizer.write_bytes(b"v2")
    identities.add(key())
    model.write_bytes(b"v2")
    identities.add(key())
    monkeypatch.setattr(indexed_vectors, "version", lambda name: "1.1")
    identities.add(key())
    assert len(identities) == 5


def test_mixed_batch_preserves_order_and_non_embedding_fields(reuse, monkeypatch):
    service, provider, calls, requests, existing = reuse
    initial = _docs(4)
    service._embed_documents(initial)
    assert not requests
    existing.extend(map(_indexed, initial))
    updates = _docs(5)
    updates[0]["title"] = "Manager"
    updates[2]["location"] = "SG"
    updates[4]["governed_skills"].append("SQL")
    with capture_totals() as totals:
        service._embed_documents(updates, incremental=True)
    assert totals.snapshot()["vectors_computed"] == 3
    assert totals.snapshot()["vectors_reused"] == 2
    assert len(calls[1]) == 3
    assert calls[1][0].startswith("Manager") and "Developer 1" in calls[1][1] and "SQL" in calls[1][2]
    assert updates[2]["location"] == "SG"
    assert updates[2][indexed_vectors.SIGNATURE] == initial[2][indexed_vectors.SIGNATURE]
    assert updates[0][indexed_vectors.SIGNATURE] != initial[0][indexed_vectors.SIGNATURE]
    service._embed_documents(_docs(4), incremental=True)
    assert len(calls) == 2
    monkeypatch.setattr(provider, "index_profile", lambda: b"new model")
    service._embed_documents(_docs(), incremental=True)
    assert len(calls[-1]) == 3 and len(calls) == 3
    # Explicit full reindex always recomputes.
    service._embed_documents(_docs())
    assert len(calls) == 4 and len(requests) == 3


@pytest.mark.parametrize("fault", [
    "unknown_meta", "db_id", "id", "changed", "missing", "nan", "infinity", "malformed",
    "multi", "zero", "wrong_dimensions", "boolean", "regenerate", "not_readable",
])
def test_unverifiable_index_always_falls_back(reuse, fault, monkeypatch):
    service, provider, calls, requests, existing = reuse
    docs = _docs(1)
    service._embed_documents(docs)
    row = _indexed(deepcopy(docs[0]))
    existing.append(row)
    entry = row._vectors[NAME]
    if fault == "unknown_meta":
        del row.onnx_vector_signature
    elif fault in ("id", "db_id"):
        setattr(row, fault, "different")
    elif fault == "missing":
        del row._vectors
    elif fault == "regenerate":
        entry["regenerate"] = True
    elif fault == "not_readable":
        def fail(_params):
            raise RuntimeError("index read unavailable")
        monkeypatch.setattr(service._vector_reader, "get_documents", fail)
    else:
        entry["embeddings"] = {
            "changed": [[0.8, 0.6]], "nan": [[float("nan"), 1]], "infinity": [[float("inf"), 0]],
            "malformed": "invalid", "multi": [[0.6, 0.8], [0.6, 0.8]],
            "zero": [[0, 0]], "wrong_dimensions": [[1]], "boolean": [[True, 0]],
        }[fault]
    updated = _docs(1)
    service._embed_documents(updated, incremental=True)
    assert calls[0] == calls[1] and updated == docs


def test_reuse_is_optional_and_cannot_swallow_inference_failures(reuse, monkeypatch):
    service, provider, calls, requests, existing = reuse
    monkeypatch.setattr(settings, "onnx_reuse_indexed_vectors", False)
    docs = _docs()
    service._embed_documents(docs, incremental=True)
    assert not requests and all(indexed_vectors.SIGNATURE not in d for d in docs)
    monkeypatch.setattr(settings, "onnx_reuse_indexed_vectors", True)

    def unavailable():
        raise FileNotFoundError("missing metadata")

    monkeypatch.setattr(provider, "index_profile", unavailable)
    service._embed_documents(_docs(), incremental=True)
    assert len(calls) == 2 and not requests

    def broken(texts):
        raise RuntimeError("inference failed")

    monkeypatch.setattr(provider, "embed_texts", broken)
    with pytest.raises(RuntimeError, match="inference failed"):
        service._embed_documents(_docs(), incremental=True)


def test_lookup_batches_are_bounded(reuse):
    service, _, calls, requests, _ = reuse
    service._embed_documents(_docs(130), incremental=True)
    assert [req["limit"] for req in requests] == [64, 64, 2]
    assert len(calls) == 1 and len(calls[0]) == 130


def test_partial_hit_or_reordering_recomputes_the_original_onnx_group(reuse):
    service, _, calls, _, existing = reuse
    initial = _docs(5)
    service._embed_documents(initial)
    existing.extend(map(_indexed, initial))
    existing[0]._vectors[NAME]["embeddings"] = []
    service._embed_documents(_docs(5), incremental=True)
    assert calls[1] == calls[0][:2]
    shuffled = _docs(5)
    shuffled[2], shuffled[3] = shuffled[3], shuffled[2]
    service._embed_documents(shuffled, incremental=True)
    assert calls[2] == [calls[0][i] for i in [0, 1, 3, 2]]


def test_unavailable_optional_read_backs_off_but_keeps_signing_new_documents(reuse, monkeypatch):
    service, _, calls, _, _ = reuse
    attempts = []

    def denied(_request):
        attempts.append(1)
        raise PermissionError()

    monkeypatch.setattr(service._vector_reader, "get_documents", denied)
    for _ in range(3):
        docs = _docs(4)
        service._embed_documents(docs, incremental=True)
        assert all(indexed_vectors.SIGNATURE in doc for doc in docs)
    assert len(attempts) == 1 and len(calls) == 3


def test_single_incremental_group_is_stable_when_row_order_changes(reuse, monkeypatch):
    service, _, calls, _, existing = reuse
    original = _docs(2)
    original.reverse()
    service._embed_documents(original, incremental=True)
    assert [d["db_id"] for d in original] == ["db1", "db0"]
    existing.extend(map(_indexed, original))
    update = _docs(2)
    with capture_totals() as metrics:
        service._embed_documents(update, incremental=True)
    assert len(calls) == 1
    assert metrics.snapshot()["vectors_reused"] == 2
    assert update == list(reversed(original))

    # Identical single-call ordering even if reuse is disabled. A changed
    # description still requires full recomputation with the original partner.
    update[1]["description"] = "Different description"
    service._embed_documents(update, incremental=True)
    assert len(calls) == 2 and len(calls[-1]) == 2
    assert calls[-1][0] == calls[0][0] and calls[-1][1] != calls[0][1]
    monkeypatch.setattr(settings, "onnx_reuse_indexed_vectors", False)
    service._embed_documents(list(reversed(update)), incremental=True)
    assert calls[-1] == calls[-2]
