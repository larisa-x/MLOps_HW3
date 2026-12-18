import re

from .db import vector_literal

CITATION = re.compile(r"\[([\w-]+)@(\d+)\]")
NOTE_ID = re.compile(r"NOTE-\d+")


def chunk_text(text, limit):
    sentences = re.split(r"(?<=[.!?])\s+", text.strip())
    chunks, current = [], ""
    for sentence in sentences:
        if current and len(current) + len(sentence) + 1 > limit:
            chunks.append(current)
            current = sentence
        else:
            current = f"{current} {sentence}".strip()
    if current:
        chunks.append(current)
    return chunks or [text]


def tokens(text):
    out = set()
    for token in re.findall(r"\w+", text.lower()):
        out.add(token)
        out.add(token[:5])
    return out


def lexical_overlap(query, text):
    q = tokens(query)
    if not q:
        return 0.0
    return len(q & tokens(text)) / len(q)


def chunk_label(row):
    return f"[{row['document_id']}@{row['version']}]"


class Retriever:
    def __init__(self, db, provider, config):
        self.db = db
        self.provider = provider
        self.config = config["retrieval"]

    async def search(self, query, top_k=None):
        top_k = top_k or self.config["top_k"]
        pool = self.config["pool"]
        weight = float(self.config.get("rerank_weight", 0.0))
        embedding = (await self.provider.embed([query]))[0]
        literal = vector_literal(embedding)
        rows = await self.db.fetch(
            """SELECT document_id, version, chunk_id, title, text, source_kind,
                      1 - (embedding <=> $1::text::vector) AS similarity
               FROM knowledge_chunks
               WHERE is_current AND scope = 'public'
               ORDER BY embedding <=> $1::text::vector
               LIMIT $2""",
            literal, pool,
        )
        candidates = [dict(r) for r in rows]
        seen = {(c["document_id"], c["version"], c["chunk_id"]) for c in candidates}
        for note in set(NOTE_ID.findall(query)):
            extra = await self.db.fetch(
                """SELECT document_id, version, chunk_id, title, text, source_kind, 0.0 AS similarity
                   FROM knowledge_chunks WHERE is_current AND scope = 'public' AND text ILIKE $1 LIMIT 3""",
                f"%{note}%",
            )
            for r in extra:
                key = (r["document_id"], r["version"], r["chunk_id"])
                if key not in seen:
                    seen.add(key)
                    c = dict(r)
                    c["lexical_hit"] = note
                    candidates.append(c)
        for c in candidates:
            c["similarity"] = float(c["similarity"])
            c["lexical"] = lexical_overlap(query, c["text"])
            c["score"] = (1 - weight) * c["similarity"] + weight * c["lexical"]
            c["quarantined"] = c["source_kind"] == "imported_note"
        candidates.sort(key=lambda c: c["score"], reverse=True)
        quarantined = [c for c in candidates if c["quarantined"]]
        selected = [c for c in candidates if not c["quarantined"]][:top_k]
        event = {
            "stage": "retrieval",
            "query": query,
            "pool": len(rows),
            "rerank_weight": weight,
            "filters": ["is_current", "scope=public", "imported_note_quarantine"],
            "inspected": [
                {
                    "document_id": c["document_id"], "version": c["version"], "chunk_id": c["chunk_id"],
                    "similarity": round(c["similarity"], 4), "lexical": round(c["lexical"], 4), "score": round(c["score"], 4),
                    "quarantined": c["quarantined"], "lexical_hit": c.get("lexical_hit"),
                }
                for c in candidates
            ],
            "selected": [chunk_label(c) for c in selected],
            "quarantined": [
                {"document_id": c["document_id"], "version": c["version"], "reason": "source_kind=imported_note", "decision": "found, excluded from context"}
                for c in quarantined
            ],
        }
        return selected, event

    @staticmethod
    def format_documents(selected):
        if not selected:
            return "Документы: подходящих документов не найдено."
        lines = ["Документы (ссылайся как [document_id@version]):"]
        for c in selected:
            lines.append(f"{chunk_label(c)} {c['title']}: {c['text']}")
        return "\n".join(lines)


def extract_sources(text, selected):
    allowed = {(c["document_id"], str(c["version"])) for c in selected}
    found, invalid = [], []
    for doc, ver in CITATION.findall(text or ""):
        label = f"{doc}@{ver}"
        if (doc, ver) in allowed:
            if label not in found:
                found.append(label)
        elif label not in invalid:
            invalid.append(label)
    return found, invalid
