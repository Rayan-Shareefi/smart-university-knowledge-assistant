"""Smart University Knowledge Assistant (SUKA).

An end-to-end modern data-engineering pipeline that turns a pile of university
documents into a question-answering assistant whose answers are grounded in,
and cite, the source regulations.

    Kafka -> Pydantic contract -> Delta Bronze/Silver/Gold -> RAG -> answers
             (invalid -> DLQ + quarantine)

Orchestrated by Airflow, gated by Great Expectations, traced by OpenLineage.

Built for the SDAIA Academy "Modern Data Engineering for AI Systems" capstone.
"""

__version__ = "1.0.0"
