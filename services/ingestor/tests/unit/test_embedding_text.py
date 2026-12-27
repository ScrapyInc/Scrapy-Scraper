from dataclasses import replace

import pytest

from ingestor.embeddings.text import (
    CONTRACT,
    EmbeddingContract,
    contract_from_record,
    document_text,
    embedding_text,
    fingerprint,
)
from tests.helpers import must


def test_formats_source_text_without_product_identity_or_price() -> None:
    fields = {
        "item_name": "  חלב\t3%  ",
        "manufacture_name": "  תנובה ",
        "manufacture_item_description": "חלב\n3%",
        "quantity": "01.50",
        "unit_qty": " ליטר ",
        "item_code": "000123",
        "item_price": "10.99",
    }

    assert embedding_text(fields) == "חלב 3%\nתנובה\n01.50 ליטר"
    changed = dict(fields, item_price="11.99", item_code="000124", item_status="0")
    assert fingerprint(must(embedding_text(fields))) == fingerprint(must(embedding_text(changed)))


def test_description_and_partial_package_are_supported() -> None:
    assert embedding_text({"manufacture_item_description": "Milk, 3%.", "quantity": "0.50"}) == (
        "Milk, 3%.\n0.50"
    )
    assert (
        embedding_text(
            {
                "item_name": "Milk",
                "manufacture_name": "Dairy",
                "manufacture_item_description": "Whole milk",
                "unit_qty": "L",
            }
        )
        == "Milk\nDairy\nWhole milk\nL"
    )


def test_manufacturer_and_package_alone_are_ineligible() -> None:
    assert embedding_text({"item_name": "\t", "manufacture_name": "Dairy", "quantity": "1"}) is None


def test_gemini_2_document_text_uses_the_literal_pipe_format_without_task_type() -> None:
    passage = "Milk\nDairy\n1 L"
    assert document_text(passage, CONTRACT) == "title: none | text: Milk\nDairy\n1 L"
    gemini_2 = EmbeddingContract(model="gemini-embedding-2")
    assert document_text(passage, gemini_2) == f"title: none | text: {passage}"


def test_gemini_1_document_text_stays_raw_passage_text() -> None:
    contract = EmbeddingContract(model="gemini-embedding-001")
    passage = "Milk\nDairy\n1 L"
    assert document_text(passage, contract) == passage
    assert contract.task == "RETRIEVAL_DOCUMENT"


def test_default_contract_is_gemini_2_with_retrieval_document_task() -> None:
    assert CONTRACT.model == "gemini-embedding-2"
    assert CONTRACT.task == "RETRIEVAL_DOCUMENT"
    assert CONTRACT.dimensions == 768
    assert CONTRACT.text_version == 2


def test_contract_from_record_ignores_obsolete_nvidia_and_dual_vector_keys() -> None:
    record: dict[str, object] = {
        "text_version": 1,
        "model": "nvidia/nemotron-3.5-embed-8b",
        "input_type": "passage",
        "short_dimensions": 768,
        "dimensions": 2048,
        "product_fields": ["item_name", "quantity"],
        "revision": 3,
    }
    contract = contract_from_record(record)
    assert contract == EmbeddingContract(
        text_version=1,
        model="nvidia/nemotron-3.5-embed-8b",
        dimensions=2048,
        product_fields=("item_name", "quantity"),
        revision=3,
    )
    assert not hasattr(contract, "input_type")
    assert not hasattr(contract, "short_dimensions")


def test_contract_from_record_defaults_to_the_current_contract() -> None:
    assert contract_from_record(None) is CONTRACT


def test_default_passage_fingerprint_tracks_the_current_contract() -> None:
    passage = embedding_text(
        {
            "item_name": "Milk",
            "manufacture_name": "Dairy",
            "manufacture_item_description": "Milk",
            "quantity": "1",
            "unit_qty": "L",
        }
    )
    assert passage == "Milk\nDairy\n1 L"
    assert fingerprint(passage) == fingerprint(passage, CONTRACT)
    assert fingerprint(passage) != fingerprint(passage, replace(CONTRACT, text_version=1))


def test_custom_passage_uses_only_selected_fields_in_order() -> None:
    fields = {
        "item_name": "Milk",
        "manufacture_name": "Dairy",
        "manufacture_item_description": "Milk",
        "quantity": "1",
        "unit_qty": "L",
    }
    contract = EmbeddingContract(
        product_fields=("unit_qty", "quantity", "manufacture_item_description")
    )
    assert embedding_text(fields, contract) == "L 1\nMilk"


@pytest.mark.parametrize(
    "variant",
    [
        replace(CONTRACT, text_version=3),
        replace(CONTRACT, model="gemini-embedding-001"),
        replace(CONTRACT, task="RETRIEVAL_QUERY"),
        replace(CONTRACT, dimensions=1024),
        replace(CONTRACT, product_fields=("quantity", "unit_qty", "item_name")),
        replace(CONTRACT, revision=2),
    ],
)
def test_fingerprint_includes_each_part_of_embedding_contract(variant: EmbeddingContract) -> None:
    text = "Milk\n1 L"
    contract = EmbeddingContract()
    assert fingerprint(text, contract) != fingerprint(text, variant)
    assert fingerprint(text, contract) != fingerprint("Milk\n2 L", contract)
    assert fingerprint(text, contract) == fingerprint(text)
