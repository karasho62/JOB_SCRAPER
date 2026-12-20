"""Integrity checks for reusing our own ONNX output from the search index."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from hashlib import file_digest, sha256
from importlib.metadata import version
import json
import math
import os
import platform
from struct import pack
from typing import Any

from app.config import settings
from app.search.embedding_contract import MEILISEARCH_EMBEDDER_NAME

SIGNATURE = "onnx_vector_signature"


def _asset_digest(path: str) -> str:
    with open(path, "rb") as asset:
        return file_digest(asset, "sha256").hexdigest()


def profile_key(
    tokenizer: str, model: str, *, name: str, dimensions: int, max_length: int, batch_size: int,
) -> bytes:
    # Revise the format if tokenization, pooling or normalization changes.
    profile = (
        "onnx-mean-l2-v2", platform.machine(), name, dimensions, max_length, batch_size,
        min(settings.onnx_intra_op_threads, max(1, os.cpu_count() or 4)),
        version("onnxruntime"), version("tokenizers"), version("numpy"),
        _asset_digest(tokenizer), _asset_digest(model),
    )
    return sha256(json.dumps(profile, separators=(",", ":")).encode()).digest()


def group_profiles(profile: bytes, texts: list[str], batch_size: int) -> list[bytes]:
    """Quantization and padding can depend on every input in the encoder call."""
    keys: list[bytes] = []
    for start in range(0, len(texts), batch_size):
        group = texts[start:start + batch_size]
        digest = sha256(profile)
        digest.update(json.dumps(group, separators=(",", ":")).encode())
        keys.extend([digest.digest()] * len(group))
    return keys


def signature(profile: bytes, doc: Mapping[str, Any], text: str, vector: Sequence[float]) -> str:
    """Bind both identities and the exact encoder input to the stored float32 vector."""
    identity = json.dumps([doc["id"], doc["db_id"], text], separators=(",", ":"))
    digest = sha256(profile)
    digest.update(identity.encode())
    digest.update(pack(f"<{len(vector)}f", *vector))
    return digest.hexdigest()


def verified_vector(
    row: Any, *, doc: Mapping[str, Any], text: str, profile: bytes, dimensions: int,
) -> list[float] | None:
    """Accept a single explicit, unit-normalized vector from a matching document."""
    if getattr(row, "db_id", None) != doc["db_id"] or getattr(row, "id", None) != doc["id"]:
        return None
    marker = getattr(row, SIGNATURE, None)
    vectors = getattr(row, "_vectors", None)
    if not isinstance(marker, str) or not isinstance(vectors, dict):
        return None
    entry = vectors.get(MEILISEARCH_EMBEDDER_NAME)
    if not isinstance(entry, dict) or entry.get("regenerate") is not False:
        return None
    outputs = entry.get("embeddings")
    if not isinstance(outputs, list) or len(outputs) != 1:
        return None
    values = outputs[0]
    if not isinstance(values, list) or len(values) != dimensions:
        return None
    if any(type(x) not in (int, float) or not -1.001 <= x <= 1.001 for x in values):
        return None
    if not math.isclose(math.hypot(*values), 1.0, abs_tol=1e-4):
        return None
    if signature(profile, doc, text, values) != marker:
        return None
    return values
