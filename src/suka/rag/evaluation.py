"""Retrieval and grounding evaluation.

A RAG stage that returns *something* for every query proves nothing. These
questions have known answers, taken from `corpus/CANONICAL_FACTS.md`, so each
run can be checked on three things that actually matter:

    answer accuracy    does the reply contain the correct value
    citation presence  does it cite a source at all
    retrieval recall   is the document that genuinely holds the answer among
                       the chunks that were retrieved
    citation recall    is it among the documents the answer actually *cited* -
                       a strictly harder bar, since a cited document is one the
                       answer text drew a sentence from

Both recalls are reported because they fail differently. Retrieval recall
falling means the retriever missed the document. Citation recall falling while
retrieval recall holds means the document was found but a worse passage was
quoted, which is a ranking problem, not a retrieval one.

The stage fails when accuracy drops below `MIN_ACCURACY`, which makes it a gate
rather than a demo: a change that quietly breaks retrieval stops the pipeline.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from ..config import Settings, get_settings
from ..lineage import LineageEmitter, chroma_dataset, delta_dataset
from .answer import answer_question

log = logging.getLogger(__name__)

MIN_ACCURACY = 0.75


@dataclass(frozen=True)
class EvalQuestion:
    question: str
    expected_any: tuple[str, ...]     # answer must contain at least one of these
    expected_doc_id: str              # document that actually holds the answer


GOLD_QUESTIONS: tuple[EvalQuestion, ...] = (
    EvalQuestion(
        "What is the minimum attendance requirement for a course?",
        ("75%", "75 per cent"), "CCS-REG-002",
    ),
    EvalQuestion(
        "How many credit hours are required to complete a bachelor's degree?",
        ("132",), "CCS-GRD-001",
    ),
    EvalQuestion(
        "How many credit hours is SWE 321 Software Architecture and Design?",
        ("credit hours: 3", "3 credit hours", "swe 321 | 3"), "SWE-CRS-001",
    ),
    EvalQuestion(
        "What cumulative GPA is required to qualify for a merit scholarship?",
        ("3.50",), "SCH-SCH-001",
    ),
    EvalQuestion(
        "What is the deadline for withdrawing from a course?",
        ("week 12", "twelfth week"), "CCS-REG-001",
    ),
    EvalQuestion(
        "What secondary school average is required for undergraduate admission?",
        ("80%", "80 per cent"), "ADM-ADM-001",
    ),
    EvalQuestion(
        "How much is the library overdue fine per day?",
        ("SAR 2", "2 per item"), "LIB-REG-001",
    ),
    EvalQuestion(
        "How many credit hours does the MSc programme require?",
        ("42",), "GRS-REG-001",
    ),
    EvalQuestion(
        "What happens after three consecutive academic warnings?",
        ("dismiss",), "CCS-REG-003",
    ),
    EvalQuestion(
        "What is the maximum number of credit hours that can be transferred?",
        ("40",), "ADM-ADM-002",
    ),
    EvalQuestion(
        "What is the weight of the final examination in the course grade?",
        ("40%", "40 per cent"), "CCS-EXM-001",
    ),
    EvalQuestion(
        "What minimum cumulative GPA is needed to graduate?",
        ("2.00",), "CCS-GRD-001",
    ),
)


@dataclass
class QuestionResult:
    question: str
    answered: bool
    answer: str
    correct: bool
    cited: bool
    expected_doc_id: str
    cited_doc_ids: list[str] = field(default_factory=list)
    retrieved_expected_doc: bool = False
    cited_expected_doc: bool = False
    top_rerank_score: float | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "question": self.question,
            "answered": self.answered,
            "answer": self.answer,
            "correct": self.correct,
            "cited": self.cited,
            "expected_doc_id": self.expected_doc_id,
            "cited_doc_ids": self.cited_doc_ids,
            "retrieved_expected_doc": self.retrieved_expected_doc,
            "cited_expected_doc": self.cited_expected_doc,
            "top_rerank_score": self.top_rerank_score,
        }


@dataclass
class EvalReport:
    results: list[QuestionResult]

    @property
    def total(self) -> int:
        return len(self.results)

    @property
    def accuracy(self) -> float:
        return round(sum(r.correct for r in self.results) / max(self.total, 1), 3)

    @property
    def citation_rate(self) -> float:
        return round(sum(r.cited for r in self.results) / max(self.total, 1), 3)

    @property
    def doc_recall(self) -> float:
        """Was the document holding the answer among the retrieved chunks?"""
        return round(sum(r.retrieved_expected_doc for r in self.results) / max(self.total, 1), 3)

    @property
    def citation_recall(self) -> float:
        """Was it among the documents the answer actually cited? Stricter."""
        return round(sum(r.cited_expected_doc for r in self.results) / max(self.total, 1), 3)

    def as_dict(self) -> dict[str, Any]:
        return {
            "questions": self.total,
            "answer_accuracy": self.accuracy,
            "citation_rate": self.citation_rate,
            "expected_doc_recall": self.doc_recall,
            "expected_doc_citation_recall": self.citation_recall,
            "min_accuracy_required": MIN_ACCURACY,
            "passed": self.accuracy >= MIN_ACCURACY,
            "results": [r.as_dict() for r in self.results],
        }

    def summary_line(self) -> str:
        return (
            f"RAG evaluation: accuracy {self.accuracy:.0%} "
            f"({sum(r.correct for r in self.results)}/{self.total}), "
            f"citations {self.citation_rate:.0%}, "
            f"retrieval recall {self.doc_recall:.0%}, "
            f"citation recall {self.citation_recall:.0%}"
        )


def evaluate(
    *,
    settings: Settings | None = None,
    emitter: LineageEmitter | None = None,
    raise_on_failure: bool = True,
) -> EvalReport:
    settings = settings or get_settings()
    emitter = emitter or LineageEmitter(settings)
    paths = settings.paths

    with emitter.stage(
        "rag.evaluate",
        description="Answer the gold-standard question set and verify answers are correct and cited",
        inputs=[
            chroma_dataset(settings.rag.collection_name, paths.vectorstore),
            delta_dataset(paths.silver_chunks, paths.data_root),
        ],
        outputs=[{"namespace": f"file://{paths.evidence.as_posix()}", "name": "rag_evaluation"}],
    ) as run:
        results: list[QuestionResult] = []

        for gold in GOLD_QUESTIONS:
            answer = answer_question(gold.question, settings=settings)
            text_lower = answer.text.lower()
            correct = any(exp.lower() in text_lower for exp in gold.expected_any)
            retrieved_expected = gold.expected_doc_id in {c.doc_id for c in answer.contexts}

            results.append(
                QuestionResult(
                    question=gold.question,
                    answered=answer.answered,
                    answer=answer.text,
                    correct=correct,
                    cited=bool(answer.citations),
                    expected_doc_id=gold.expected_doc_id,
                    cited_doc_ids=answer.cited_doc_ids,
                    retrieved_expected_doc=retrieved_expected,
                    cited_expected_doc=gold.expected_doc_id in answer.cited_doc_ids,
                    top_rerank_score=(
                        round(answer.contexts[0].rerank_score, 3)
                        if answer.contexts and answer.contexts[0].rerank_score is not None
                        else None
                    ),
                )
            )
            log.info(
                "  %s %s -> %s",
                "OK  " if correct else "MISS",
                gold.question[:64],
                answer.text[:96].replace("\n", " "),
            )

        report = EvalReport(results=results)
        run.record(
            questions=report.total,
            accuracy=report.accuracy,
            citation_rate=report.citation_rate,
            doc_recall=report.doc_recall,
            citation_recall=report.citation_recall,
        )
        log.info(report.summary_line())

        if raise_on_failure and report.accuracy < MIN_ACCURACY:
            missed = [r.question for r in results if not r.correct]
            raise RuntimeError(
                f"RAG evaluation failed: accuracy {report.accuracy:.0%} is below the required "
                f"{MIN_ACCURACY:.0%}. Unanswered correctly: {missed}"
            )

    return report
