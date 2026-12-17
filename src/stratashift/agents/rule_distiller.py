"""Agent-to-Deterministic Rule Distillation Engine.

Every time a Hydrogen repair loop or Neon `xhigh` escalation solves an enterprise
SAS semantic trap and reaches 100% Data Parity, this module:

1. Parses the verified Python artifact with `ast` to extract reusable standalone
   helper functions (`def sas_*`, `def _parse_*`, `def _round_*`, `def _clean_*`)
   and verified root-cause invariants (`translation_notes`).
2. Persists deduplicated `DistilledRule` entries into SQLite `StateStore`.
3. Appends AST-validated deterministic helpers into `output_dir / shared/sas_compat.py`
   and injects distilled semantic invariants into `ArchitectureContract.semantic_rules`
   so all downstream waves reuse the solved enterprise idiom immediately.
"""

from __future__ import annotations

import ast
import hashlib
from pathlib import Path

from stratashift.models import (
    ArchitectureContract,
    DistilledRule,
    GeneratedArtifact,
    MigrationUnit,
)
from stratashift.state import StateStore

_DISTILLABLE_PREFIXES = (
    "sas_",
    "_parse_",
    "_round_",
    "_clean_",
    "_coerce_",
    "_format_",
    "parse_",
    "round_",
)


def _rule_id(hazard_code: str, helper_name: str, invariant: str) -> str:
    payload = f"{hazard_code}|{helper_name}|{invariant}".encode()
    return f"RULE-{hashlib.sha256(payload).hexdigest()[:10].upper()}"


def extract_reusable_helpers(code: str) -> list[tuple[str, str]]:
    """Extract AST-validated standalone helper functions from a verified Python artifact."""
    try:
        tree = ast.parse(code)
    except SyntaxError:
        return []

    lines = code.splitlines()
    helpers: list[tuple[str, str]] = []
    for node in tree.body:
        if not isinstance(node, ast.FunctionDef):
            continue
        name = node.name
        if name in ("run_local", "run_databricks") or name.startswith("transform_"):
            continue
        if not name.startswith(_DISTILLABLE_PREFIXES):
            continue
        if node.lineno is None or node.end_lineno is None:
            continue
        snippet = "\n".join(lines[node.lineno - 1 : node.end_lineno]).strip()
        # Only distill concise, self-contained helpers (<= 45 lines)
        if 2 <= len(snippet.splitlines()) <= 45:
            try:
                ast.parse(snippet)
                helpers.append((name, snippet))
            except SyntaxError:
                continue
    return helpers


class RuleDistiller:
    """Distills verified repair fixes into reusable deterministic rules & shared helpers."""

    def __init__(self, state: StateStore, output_dir: Path) -> None:
        self.state = state
        self.output_dir = Path(output_dir)

    def distill_from_verified_repair(
        self,
        *,
        unit: MigrationUnit,
        artifact: GeneratedArtifact,
        contract: ArchitectureContract | None = None,
    ) -> list[DistilledRule]:
        """Extract reusable helpers & root-cause invariants from a newly verified repair."""
        existing_by_id = {r.rule_id: r for r in self.state.list_distilled_rules()}
        primary_hazard = unit.hazards[0].code if unit.hazards else "ENTERPRISE_PATTERN"
        distilled: list[DistilledRule] = []

        # 1. Extract reusable helper functions from verified Python code
        for fn_name, fn_code in extract_reusable_helpers(artifact.code):
            invariant = (
                f"Reuse verified deterministic helper `{fn_name}()` in `shared/sas_compat.py` "
                f"(distilled from `{unit.unit_id}` for {primary_hazard})."
            )
            rid = _rule_id(primary_hazard, fn_name, fn_name)
            if rid in existing_by_id:
                updated = existing_by_id[rid].model_copy(
                    update={"reuse_count": existing_by_id[rid].reuse_count + 1}
                )
                self.state.upsert_distilled_rule(updated)
                distilled.append(updated)
                continue

            rule = DistilledRule(
                rule_id=rid,
                hazard_code=primary_hazard,
                title=f"Distilled helper `{fn_name}` ({primary_hazard})",
                semantic_invariant=invariant,
                helper_name=fn_name,
                helper_code=fn_code,
                source_unit_id=unit.unit_id,
                reuse_count=1,
            )
            self.state.upsert_distilled_rule(rule)
            self._append_helper_to_shared_compat(rule, contract)
            distilled.append(rule)

        # 2. Extract Neon / Hydrogen root-cause invariants from translation_notes
        for note in artifact.translation_notes:
            clean_note = note.strip()
            if not clean_note or len(clean_note) < 18:
                continue
            if not any(
                k in clean_note.lower()
                for k in ("root cause", "missing", "round", "date", "merge", "nodupkey", "retain", "format", "float")
            ):
                continue
            rid = _rule_id(primary_hazard, "invariant", clean_note[:160])
            if rid in existing_by_id:
                continue
            rule = DistilledRule(
                rule_id=rid,
                hazard_code=primary_hazard,
                title=f"Verified invariant ({primary_hazard})",
                semantic_invariant=clean_note[:240],
                source_unit_id=unit.unit_id,
                reuse_count=1,
            )
            self.state.upsert_distilled_rule(rule)
            if contract is not None and rule.semantic_invariant not in contract.semantic_rules:
                contract.semantic_rules.append(rule.semantic_invariant)
            distilled.append(rule)

        if contract is not None and distilled:
            self.state.save_contract(contract)

        return distilled

    def _append_helper_to_shared_compat(
        self,
        rule: DistilledRule,
        contract: ArchitectureContract | None,
    ) -> None:
        if not rule.helper_code or not rule.helper_name:
            return
        rel_mod = (
            contract.shared_utilities_module
            if contract is not None
            else "shared/sas_compat.py"
        )
        compat_path = self.output_dir / rel_mod
        compat_path.parent.mkdir(parents=True, exist_ok=True)
        existing_src = (
            compat_path.read_text(encoding="utf-8")
            if compat_path.exists()
            else '"""Shared StrataShift SAS compatibility helpers."""\n\nfrom __future__ import annotations\n'
        )
        if f"def {rule.helper_name}(" in existing_src:
            return

        candidate_src = (
            existing_src.rstrip()
            + f"\n\n\n# --- Distilled Rule {rule.rule_id} (from {rule.source_unit_id}) ---\n"
            + rule.helper_code
            + "\n"
        )
        # Validate resulting module compiles cleanly before writing!
        try:
            ast.parse(candidate_src)
        except SyntaxError:
            return
        compat_path.write_text(candidate_src, encoding="utf-8")
        if contract is not None:
            contract.shared_utilities_code = candidate_src
            if rule.semantic_invariant not in contract.semantic_rules:
                contract.semantic_rules.append(rule.semantic_invariant)
