from dataclasses import replace

import pytest

from ingestor.embeddings.text import EmbeddingContract, embedding_text, fingerprint


def test_formats_source_text_without_product_identity_or_price():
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
    assert fingerprint(embedding_text(fields)) == fingerprint(embedding_text(changed))


def test_description_and_partial_package_are_supported():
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


def test_manufacturer_and_package_alone_are_ineligible():
    assert embedding_text({"item_name": "\t", "manufacture_name": "Dairy", "quantity": "1"}) is None


def test_default_passage_matches_the_fingerprint_of_existing_revisions():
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
    assert (
        fingerprint(passage) == "44ba94fbf42c0e8234740739e69e261effcb721cf3ac99ad50a9e7ab38fd7647"
    )


def test_custom_passage_uses_only_selected_fields_in_order():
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
    "changes",
    [
        {"text_version": 2},
        {"model": "another-model"},
        {"input_type": "query"},
        {"dimensions": 1024},
        {"short_dimensions": 512},
        {"product_fields": ("quantity", "unit_qty", "item_name")},
        {"revision": 2},
    ],
)
def test_fingerprint_includes_each_part_of_embedding_contract(changes):
    text = "Milk\n1 L"
    contract = EmbeddingContract()
    assert fingerprint(text, contract) != fingerprint(text, replace(contract, **changes))
    assert fingerprint(text, contract) != fingerprint("Milk\n2 L", contract)
    assert fingerprint(text, contract) == fingerprint(text)
