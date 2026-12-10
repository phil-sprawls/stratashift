"""Tests for the multi-tier deterministic Parity Proof Engine."""

from __future__ import annotations

from stratashift.config import ParityConfig
from stratashift.parity.engine import ParityEngine
from stratashift.parity.loaders import TabularDataset


def test_parity_passes_with_sas_missing_and_whitespace_normalization() -> None:
    legacy = TabularDataset(
        name="customers",
        columns=["CUSTOMER_ID", "NAME", "BALANCE"],
        rows=[
            {"CUSTOMER_ID": "C001", "NAME": "ALICE   ", "BALANCE": "100.0000001"},
            {"CUSTOMER_ID": "C002", "NAME": "BOB", "BALANCE": "."},
        ],
    )
    target = TabularDataset(
        name="customers",
        columns=["customer_id", "name", "balance"],
        rows=[
            {"customer_id": "C002", "name": "BOB", "balance": None},
            {"customer_id": "C001", "name": "ALICE", "balance": 100.0},
        ],
    )

    cert = ParityEngine(ParityConfig()).compare(
        unit_id="u1",
        dataset_name="customers",
        legacy=legacy,
        target=target,
        key_columns=["customer_id"],
    )

    assert cert.passed is True
    assert cert.overall_score == 1.0
    assert cert.matched_rows == 2
    assert cert.mismatched_cell_count == 0
    assert cert.legacy_checksum_sha256 == cert.target_checksum_sha256
    assert len(cert.certificate_sha256) == 64


def test_parity_detects_missing_rows_and_value_drift() -> None:
    legacy = TabularDataset(
        name="scores",
        columns=["customer_id", "risk_score", "risk_band"],
        rows=[
            {"customer_id": "C001", "risk_score": 12.67, "risk_band": "LOW"},
            {"customer_id": "C002", "risk_score": 54.71, "risk_band": "MEDIUM"},
            {"customer_id": "C006", "risk_score": 2.0, "risk_band": "LOW"},
        ],
    )
    # Simulates an inner-join bug dropping C006 + score drift on C002
    target = TabularDataset(
        name="scores",
        columns=["customer_id", "risk_score", "risk_band"],
        rows=[
            {"customer_id": "C001", "risk_score": 12.67, "risk_band": "LOW"},
            {"customer_id": "C002", "risk_score": 60.00, "risk_band": "MEDIUM"},
        ],
    )

    cert = ParityEngine().compare(
        unit_id="03_risk_scoring",
        dataset_name="scores",
        legacy=legacy,
        target=target,
        key_columns=["customer_id"],
    )

    assert cert.passed is False
    assert cert.missing_in_target_count == 1
    assert cert.mismatched_cell_count == 1
    assert any(s.diff_kind == "missing_in_target" for s in cert.diff_samples)
    assert any(
        s.diff_kind == "value_mismatch" and s.column == "risk_score"
        for s in cert.diff_samples
    )
