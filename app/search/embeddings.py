"""Lazy multilingual embeddings and cosine ranking for document chunks."""

from __future__ import annotations

from functools import lru_cache
from math import sqrt

from app.core.config import get_settings


@lru_cache(maxsize=2)
def get_embedder(model_name: str | None = None):
    settings = get_settings()
    selected = model_name or settings.embedding_model
    try:
        from sentence_transformers import SentenceTransformer
    except ImportError as exc:
        raise RuntimeError(
            "Install sentence-transformers to enable multilingual semantic search"
        ) from exc
    return MultilingualEmbedder(SentenceTransformer(selected), selected)


class MultilingualEmbedder:
    def __init__(self, model, model_name: str):
        self.model = model
        self.model_name = model_name

    def embed(self, texts: list[str], batch_size: int = 32) -> list[list[float]]:
        if "e5" in self.model_name.lower():
            texts = [text if text.startswith(("query: ", "passage: ")) else f"passage: {text}" for text in texts]
        vectors = self.model.encode(
            texts,
            batch_size=batch_size,
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=False,
        )
        return [vector.astype(float).tolist() for vector in vectors]

    def rank(self, query: str, rows: list, limit: int = 10) -> list:
        if "e5" in self.model_name.lower() and not query.startswith("query: "):
            query = f"query: {query}"
        query_vector = self.embed([query])[0]
        scored = []
        for row in rows:
            vector = row.get("embedding_json") if isinstance(row, dict) else row.embedding_json
            if not vector:
                continue
            score = cosine_similarity(query_vector, vector)
            scored.append((score, row))
        scored.sort(key=lambda item: item[0], reverse=True)
        return [(score, row) for score, row in scored[:limit]]


def cosine_similarity(left: list[float], right: list[float]) -> float:
    if len(left) != len(right):
        return 0.0
    denominator = sqrt(sum(value * value for value in left) * sum(value * value for value in right))
    return sum(a * b for a, b in zip(left, right)) / denominator if denominator else 0.0
