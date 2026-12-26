"""Core typed domain models for StrataShift discovery, swarms, and parity proofs."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


def utc_now() -> datetime:
    return datetime.now(UTC)


class UnitStatus(str, Enum):
    """Lifecycle status of an individual legacy migration unit."""

    DISCOVERED = "discovered"
    PLANNED = "planned"
    ANALYZING = "analyzing"
    TRANSPILING = "transpiling"
    VERIFYING = "verifying"
    REPAIRING = "repairing"
    ESCALATED_TO_NEON = "escalated_to_neon"
    PARITY_VERIFIED = "parity_verified"
    FAILED = "failed"
    SKIPPED = "skipped"


class HazardSeverity(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class SemanticHazard(BaseModel):
    """A platform-specific semantic trap detected during static analysis."""

    code: str = Field(description="Short hazard code, e.g. SAS_MISSING_SORT_ORDER.")
    severity: HazardSeverity
    title: str
    description: str
    line_number: int | None = None
    snippet: str | None = None
    mitigation_hint: str = Field(
        description="Concrete translation rule for the Hydrogen transpiler."
    )


class MigrationDisposition(str, Enum):
    """Enterprise triage classification determining how a legacy unit is migrated."""

    TIER_A_AUTONOMOUS = "tier_a_autonomous"
    TIER_B_REENGINEER = "tier_b_reengineer"
    TIER_C_REPLACE = "tier_c_replace"
    RETIRE_CANDIDATE = "retire_candidate"


class ExternalFileRef(BaseModel):
    """External Excel, flat file, ODS report, or Windows UNC network-share reference."""

    direction: str = Field(description="'read', 'write', or 'read_write'")
    file_format: str = Field(
        description="'excel', 'csv', 'text', 'ods_excel', 'ods_pdf', 'sas7bdat', 'unknown'"
    )
    raw_path: str
    is_network_share: bool = False
    sheet_name: str | None = None
    proc_or_stmt: str = ""
    line_number: int | None = None
    recommended_uc_volume_path: str = ""


class LogAnomaly(BaseModel):
    """Latent legacy SAS runtime anomaly extracted from historical SAS .log files."""

    code: str
    severity: HazardSeverity
    line_number: int | None = None
    message: str
    mitigation_hint: str


class ParityWaiver(BaseModel):
    """Signed governance waiver allowing an intentional fix-forward divergence from legacy bugs."""

    waiver_id: str
    dataset_name: str
    column: str | None = Field(
        default=None,
        description="Column name to waive, or None to waive specific row key_values.",
    )
    key_values: dict[str, str] | None = Field(
        default=None,
        description="Optional exact primary-key filter scoping the waiver to specific rows.",
    )
    category: str = Field(
        default="fix_forward",
        description="'fix_forward', 'non_deterministic_sort', 'legacy_bug', or 'rounding_tolerance'",
    )
    reason: str
    approver: str
    ticket_id: str = ""
    expires_at: str | None = None


class MacroReference(BaseModel):
    """Macro definition or invocation discovered in legacy code."""

    name: str
    kind: str = Field(description="'definition' or 'invocation'")
    parameters: list[str] = Field(default_factory=list)
    line_number: int | None = None


class RootSourceEngine(str, Enum):
    """External origin system feeding a Wave 0 legacy SAS script."""

    ORACLE = "oracle"
    TERADATA = "teradata"
    DB2 = "db2"
    SNOWFLAKE = "snowflake"
    POSTGRES = "postgres"
    SQLSERVER = "sqlserver"
    ODBC = "odbc"
    SAS_READONLY = "sas_readonly"
    FILE_UNC = "file_unc"
    FILE_MAINFRAME = "file_mainframe"
    FILE_RAW = "file_raw"
    OTHER = "other"


class RootAcquisitionState(str, Enum):
    """Wave -1 acquisition & Databricks landing status of an external root source."""

    UNMAPPED = "unmapped"
    ALREADY_IN_DATABRICKS = "already_in_databricks"
    NEEDS_ACQUISITION = "needs_acquisition"
    BRIDGE_VIA_SAS_HYDRATED = "bridge_via_sas_hydrated"
    OWNER_ONLY_HANDOFF = "owner_only_handoff"


class RootSourceRef(BaseModel):
    """External root source reference discovered statically in a legacy SAS script."""

    source_id: str = Field(description="Canonical slug, e.g. 'oracle:ora.claims_hdr' or 'file_unc:rates_xlsx'.")
    engine: RootSourceEngine = RootSourceEngine.OTHER
    libref: str = ""
    object_name: str = ""
    connection_hint: str = ""
    evidence_line: int | None = None


class MigrationUnit(BaseModel):
    """A single discoverable legacy workflow unit (e.g., a .sas script or macro library)."""

    unit_id: str = Field(description="Stable slug identifier, e.g. '03_risk_scoring'.")
    source_path: str = Field(description="Path relative to source_dir.")
    absolute_path: str = Field(description="Resolved filesystem path.")
    unit_type: str = Field(
        default="workflow",
        description="Classification: 'macro_library', 'ingestion', 'transformation', 'mart', 'workflow'.",
    )
    platform: str = Field(default="sas")
    line_count: int = 0
    content_sha256: str = ""

    # Lineage & dependencies
    libnames: dict[str, str] = Field(default_factory=dict)
    includes: list[str] = Field(default_factory=list)
    macros_defined: list[MacroReference] = Field(default_factory=list)
    macros_called: list[MacroReference] = Field(default_factory=list)
    formats_defined: list[str] = Field(default_factory=list)
    formats_used: list[str] = Field(default_factory=list)
    inputs_read: list[str] = Field(default_factory=list)
    outputs_written: list[str] = Field(default_factory=list)
    procs_used: list[str] = Field(default_factory=list)
    hazards: list[SemanticHazard] = Field(default_factory=list)
    external_files: list[ExternalFileRef] = Field(default_factory=list)
    root_sources: list[RootSourceRef] = Field(default_factory=list)
    log_anomalies: list[LogAnomaly] = Field(default_factory=list)
    disposition: MigrationDisposition = MigrationDisposition.TIER_A_AUTONOMOUS
    disposition_reasons: list[str] = Field(default_factory=list)

    # Planning & runtime state
    complexity_score: float = Field(default=1.0, ge=0.0)
    wave_index: int = Field(default=0, ge=0)
    dependencies: list[str] = Field(default_factory=list)
    status: UnitStatus = UnitStatus.DISCOVERED
    attempts: int = 0
    neon_escalations: int = 0
    last_error: str | None = None


class DependencyEdge(BaseModel):
    """Directed lineage edge: source_unit_id must migrate before target_unit_id."""

    source_unit_id: str
    target_unit_id: str
    reason: str = Field(description="Dataset, %INCLUDE, macro, or format link.")
    artifact_name: str = ""


class WavePlan(BaseModel):
    """Topological wave execution plan produced by the DAG planner & refined by Neon."""

    project_name: str
    source_platform: str
    target_platform: str
    created_at: datetime = Field(default_factory=utc_now)
    units: list[MigrationUnit] = Field(default_factory=list)
    edges: list[DependencyEdge] = Field(default_factory=list)
    waves: list[list[str]] = Field(
        default_factory=list,
        description="Ordered list of waves; units within the same wave run in parallel.",
    )
    cycles_detected: list[list[str]] = Field(default_factory=list)
    total_hazards: int = 0
    estimated_autonomy_readiness: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Heuristic estimate of how autonomously this estate can be migrated.",
    )


class ArchitectureContract(BaseModel):
    """Global migration blueprint established by Gemini 4 Neon before spawning Hydrogen swarms."""

    contract_version: str = "1.0"
    created_by_model: str = "gemini-4-neon"
    created_at: datetime = Field(default_factory=utc_now)
    target_platform: str = "databricks"
    naming_conventions: dict[str, str] = Field(default_factory=dict)
    shared_utilities_module: str = Field(
        default="shared/sas_compat.py",
        description="Path to shared compatibility helpers generated for all workers.",
    )
    shared_utilities_code: str = Field(
        default="",
        description="Reusable Python/PySpark helpers for SAS macros, formats, and date/missing semantics.",
    )
    semantic_rules: list[str] = Field(
        default_factory=list,
        description="Strict platform translation invariants enforced across all Hydrogen workers.",
    )
    table_mapping: dict[str, str] = Field(
        default_factory=dict,
        description="Legacy dataset identifier -> Target Unity Catalog table name.",
    )
    wave_notes: dict[int, str] = Field(default_factory=dict)


class GeneratedArtifact(BaseModel):
    """Code and metadata produced by a Hydrogen worker (or Neon escalation) for a unit."""

    unit_id: str
    target_path: str
    language: str = "python"
    code: str
    test_code: str = ""
    test_path: str = ""
    databricks_task_spec: dict[str, Any] = Field(default_factory=dict)
    translation_notes: list[str] = Field(default_factory=list)
    hazards_addressed: list[str] = Field(default_factory=list)
    produced_by_model: str = "gemini-4-hydrogen"
    attempt_number: int = 1
    created_at: datetime = Field(default_factory=utc_now)


class ColumnProfileDiff(BaseModel):
    """Aggregate / statistical diff for a single column."""

    column: str
    legacy_dtype: str
    target_dtype: str
    dtype_compatible: bool
    legacy_nulls: int
    target_nulls: int
    legacy_sum: float | None = None
    target_sum: float | None = None
    legacy_mean: float | None = None
    target_mean: float | None = None
    legacy_min: str | None = None
    target_min: str | None = None
    legacy_max: str | None = None
    target_max: str | None = None
    mismatched_cells: int = 0
    passed: bool
    note: str = ""


class RowDiffSample(BaseModel):
    """A single row- or cell-level discrepancy surfaced for autonomous debugging."""

    key_values: dict[str, Any]
    diff_kind: str = Field(description="'missing_in_target', 'extra_in_target', or 'value_mismatch'")
    column: str | None = None
    legacy_value: Any = None
    target_value: Any = None
    delta: float | None = None


class ParityTierResult(BaseModel):
    """Outcome of one tier of the multi-tier parity proof."""

    tier_name: str
    passed: bool
    summary: str
    details: dict[str, Any] = Field(default_factory=dict)


class ParityCertificate(BaseModel):
    """Auditable, hashed proof of legacy-to-target data parity for a dataset/unit."""

    certificate_id: str
    unit_id: str
    dataset_name: str
    verified_at: datetime = Field(default_factory=utc_now)
    passed: bool
    overall_score: float = Field(ge=0.0, le=1.0)

    legacy_row_count: int = 0
    target_row_count: int = 0
    matched_rows: int = 0
    missing_in_target_count: int = 0
    extra_in_target_count: int = 0
    mismatched_cell_count: int = 0
    total_cells_compared: int = 0

    key_columns: list[str] = Field(default_factory=list)
    tiers: list[ParityTierResult] = Field(default_factory=list)
    column_diffs: list[ColumnProfileDiff] = Field(default_factory=list)
    diff_samples: list[RowDiffSample] = Field(default_factory=list)
    applied_waivers: list[ParityWaiver] = Field(default_factory=list)
    waived_cell_count: int = 0

    legacy_checksum_sha256: str = ""
    target_checksum_sha256: str = ""
    certificate_sha256: str = ""
    diagnostic_summary: str = ""


class SwarmTaskEvent(BaseModel):
    """Telemetry event emitted by Neon or a Hydrogen worker."""

    timestamp: datetime = Field(default_factory=utc_now)
    agent_role: str = Field(description="'neon_orchestrator', 'hydrogen_worker', 'parity_engine'")
    model: str
    unit_id: str | None = None
    wave_index: int | None = None
    event_type: str
    message: str
    duration_ms: float = 0.0
    input_tokens: int = 0
    output_tokens: int = 0
    metadata: dict[str, Any] = Field(default_factory=dict)


class MigrationMetrics(BaseModel):
    """Executive KPI scorecard measuring migration speed, autonomy, and parity proof."""

    run_id: str
    project_name: str
    started_at: datetime = Field(default_factory=utc_now)
    completed_at: datetime | None = None
    total_duration_seconds: float = 0.0

    total_units: int = 0
    units_verified: int = 0
    units_failed: int = 0
    units_skipped: int = 0
    units_autonomous_first_pass: int = 0
    units_repaired_by_hydrogen: int = 0
    units_resolved_by_neon: int = 0

    parity_pass_rate: float = 0.0
    autonomy_rate: float = 0.0
    mean_seconds_per_unit: float = 0.0

    neon_calls: int = 0
    hydrogen_calls: int = 0
    neon_input_tokens: int = 0
    neon_output_tokens: int = 0
    hydrogen_input_tokens: int = 0
    hydrogen_output_tokens: int = 0
    estimated_cost_usd: float = 0.0


# ---------------------------------------------------------------------------
# v0.3.0 Mixed-Estate Control Plane Models (Table Registry & Action Engine)
# ---------------------------------------------------------------------------


class TableCutoverState(str, Enum):
    """Lifecycle cutover state for a legacy SAS table in a mixed-estate migration."""

    SAS_HYDRATED = "sas_hydrated"
    MIGRATED_SHADOW = "migrated_shadow"
    PARITY_CERTIFIED = "parity_certified"
    CUTOVER_ACTIVE = "cutover_active"


class TableRegistryEntry(BaseModel):
    """Authoritative cutover record mapping a legacy SAS table to SAS-hydrated and Databricks targets."""

    legacy_name: str = Field(description="Canonical legacy dataset name, e.g. 'silver.customers_clean'.")
    sas_hydrated_table: str = Field(
        description="Unity Catalog table mirroring legacy SAS output, e.g. 'catalog.sas_hydrated.customers_clean'."
    )
    databricks_target_table: str = Field(
        description="Native migrated Unity Catalog table, e.g. 'catalog.silver_curated.customers_clean'."
    )
    routing_view_name: str = Field(
        description="Stable zero-rewrite UC view name, e.g. 'catalog.mig_routing.silver__customers_clean'."
    )
    producer_unit_id: str | None = None
    state: TableCutoverState = TableCutoverState.SAS_HYDRATED
    cohort: str = "unassigned"
    owner: str = ""
    last_certificate_id: str | None = None
    last_verified_at: datetime | None = None
    max_cert_age_hours: float = Field(default=24.0, ge=0.0)
    notes: str = ""
    updated_at: datetime = Field(default_factory=utc_now)


class UpstreamTableResolution(BaseModel):
    """Resolved runtime/migration source decision for a single upstream input table."""

    legacy_name: str
    state: TableCutoverState | None = None
    decision: str = Field(
        description="'USE_DATABRICKS', 'USE_SAS_HYDRATED', 'BLOCKED', or 'UNREGISTERED'"
    )
    resolved_table: str = ""
    routing_view: str = ""
    certificate_id: str | None = None
    cert_age_hours: float | None = None
    reason: str = ""


class UpstreamGateReport(BaseModel):
    """Pre-usage upstream parity gate result for a downstream migration unit."""

    unit_id: str
    passed: bool
    strict_mode: bool = False
    resolutions: list[UpstreamTableResolution] = Field(default_factory=list)
    blocked_tables: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class ActionPriority(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class ActionItem(BaseModel):
    """Deterministic, idempotent cross-functional enterprise action item emitted from lineage."""

    action_id: str = Field(description="Deterministic SHA-256 slug for idempotent ticket sync.")
    rule_id: str
    priority: ActionPriority
    owner_role: str = Field(description="e.g. 'Infra', 'Architecture', 'Data Science', 'Governance', 'Program Mgmt'")
    assignee: str = ""
    cohort: str = "unassigned"
    unit_id: str
    wave_index: int = 0
    title: str
    description: str
    blocking_downstream_count: int = 0
    downstream_units: list[str] = Field(default_factory=list)
    related_paths: list[str] = Field(default_factory=list)
    status: str = "open"
    labels: list[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# v0.4.0 Wave -1 Root Source Catalog & Shadow Dual-Run Circuit-Breaker Models
# ---------------------------------------------------------------------------


class RootSourceEntry(BaseModel):
    """Authoritative Wave -1 catalog record for an external root source feeding SAS."""

    source_id: str = Field(description="Canonical unique key, e.g. 'oracle:ora.claims_hdr'.")
    engine: RootSourceEngine = RootSourceEngine.OTHER
    legacy_ref: str = Field(description="Original SAS libref.table, DSN, or external path.")
    connection_hint: str = ""
    acquisition_state: RootAcquisitionState = RootAcquisitionState.UNMAPPED
    databricks_bronze_table: str = Field(
        default="",
        description="Existing or target Unity Catalog Bronze table / Volume path.",
    )
    sas_hydrated_table: str = Field(
        default="",
        description="Unity Catalog mirror of what legacy SAS sees (used for Pre-Wave-0 parity or temporary bridge).",
    )
    adapter_sql: str = Field(
        default="",
        description="Optional SQL adapter/filter reconciling Bronze schema/CDC flags to SAS semantics.",
    )
    connector_type: str = Field(
        default="",
        description="e.g. 'lakeflow_connect', 'adf', 'fivetran', 'uc_volume_sync', 'autoloader'",
    )
    owner: str = ""
    cohort: str = "unassigned"
    consumer_unit_ids: list[str] = Field(default_factory=list)
    root_parity_passed: bool | None = None
    root_parity_certificate_id: str | None = None
    root_parity_verified_at: datetime | None = None
    notes: str = ""
    updated_at: datetime = Field(default_factory=utc_now)


class RootSourceResolution(BaseModel):
    """Pre-Wave-0 resolution decision for a single external root source."""

    source_id: str
    engine: RootSourceEngine
    acquisition_state: RootAcquisitionState
    decision: str = Field(
        description="'READY_BRONZE', 'READY_SAS_BRIDGE', or 'BLOCKED'"
    )
    resolved_target: str = ""
    root_parity_passed: bool | None = None
    reason: str = ""


class RootSourceGateReport(BaseModel):
    """Wave -1 readiness gate report for a Wave 0 (or any root-consuming) unit."""

    unit_id: str
    passed: bool
    strict_mode: bool = False
    resolutions: list[RootSourceResolution] = Field(default_factory=list)
    blocked_sources: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class ShadowRunRecord(BaseModel):
    """Single business-cycle shadow dual-run verification record for burn-in tracking."""

    run_id: str
    legacy_name: str
    business_date: str = Field(description="ISO business date, e.g. '2026-12-31'.")
    is_month_end: bool = False
    certificate_id: str
    passed: bool
    overall_score: float = Field(ge=0.0, le=1.0)
    mismatched_cells: int = 0
    waived_cells: int = 0
    row_count_delta: int = 0
    circuit_breaker_triggered: bool = False
    rollback_executed: bool = False
    diagnostic_summary: str = ""
    recorded_at: datetime = Field(default_factory=utc_now)


class CutoverReadinessVerdict(BaseModel):
    """Automated multi-cycle shadow burn-in readiness verdict for production cutover."""

    legacy_name: str
    ready_for_cutover: bool
    consecutive_passes: int = 0
    required_consecutive_passes: int = 14
    month_end_passes: int = 0
    required_month_end_passes: int = 1
    total_runs: int = 0
    recent_drift_dates: list[str] = Field(default_factory=list)
    current_table_state: TableCutoverState = TableCutoverState.SAS_HYDRATED
    circuit_breaker_events: int = 0
    summary: str = ""


# ---------------------------------------------------------------------------
# v0.4.1 Enterprise Environment Probe & Auto-Adapter Models
# ---------------------------------------------------------------------------


class ProbeStatus(str, Enum):
    """Readiness status of an individual environment probe check."""

    READY = "ready"
    DEGRADED = "degraded"
    BLOCKED = "blocked"
    SKIPPED = "skipped"


class ProbeCheckResult(BaseModel):
    """Single read-only environment probe check with actionable remediation."""

    check_id: str
    category: str = Field(
        description="'local_toolchain', 'network_tls', 'databricks_rbac', or 'llm_transport'"
    )
    status: ProbeStatus
    summary: str
    remediation: str = ""
    details: dict[str, Any] = Field(default_factory=dict)


class EnvironmentProfile(BaseModel):
    """Probed enterprise environment capabilities and recommended StrataShift settings."""

    probed_at: datetime = Field(default_factory=utc_now)
    os_platform: str
    python_version: str
    overall_readiness: str = Field(
        description="'READY', 'PARTIAL', or 'OFFLINE_ONLY'"
    )
    recommended_parity_engine: str = "duckdb"
    recommended_execution_mode: str = "local_python"
    recommended_compute_mode: str = "serverless"
    recommended_llm_mode: str = "zero_llm_deterministic"

    detected_ca_bundle: str | None = None
    detected_proxy: str | None = None
    databricks_auth_mode: str | None = None
    databricks_host: str | None = None
    databricks_warehouse_id: str | None = None
    databricks_catalogs: list[str] = Field(default_factory=list)
    databricks_fmapi_endpoints: list[str] = Field(default_factory=list)
    detected_schedulers: list[str] = Field(default_factory=list)
    recommended_orchestration_mode: str = "native_databricks_workflows"
    detected_git_provider: str | None = None
    has_databricks_cli: bool = False
    detected_pip_index_url: str | None = None
    checks: list[ProbeCheckResult] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# v0.5.0 MPRINT Dynamic Macro De-Obfuscator & Kill-Before-Convert Pruner Models
# ---------------------------------------------------------------------------


class MPrintExpansionResult(BaseModel):
    """Before/after analysis of a SAS script de-obfuscated via MPRINT / CALL EXECUTE logs."""

    unit_id: str
    source_path: str
    log_path: str
    expanded_path: str = ""
    raw_disposition: MigrationDisposition
    expanded_disposition: MigrationDisposition
    promoted_tier: bool = False
    mprint_lines_captured: int = 0
    call_execute_lines_captured: int = 0
    macros_expanded: list[str] = Field(default_factory=list)
    resolved_symbols: dict[str, str] = Field(default_factory=dict)
    newly_discovered_inputs: list[str] = Field(default_factory=list)
    newly_discovered_outputs: list[str] = Field(default_factory=list)
    log_anomaly_count: int = 0
    summary: str = ""


class MPrintBatchReport(BaseModel):
    """Aggregate report across a SAS estate processed by MPrintDeobfuscator."""

    total_scripts_scanned: int = 0
    scripts_with_logs: int = 0
    scripts_expanded: int = 0
    tier_b_promoted_to_tier_a: int = 0
    total_newly_discovered_tables: int = 0
    results: list[MPrintExpansionResult] = Field(default_factory=list)


class RuntimeTelemetryEntry(BaseModel):
    """Normalized execution & access telemetry record (Autosys, Control-M, LSF, SAS Audit)."""

    identifier: str = Field(description="Script path, filename, or unit_id from scheduler export.")
    last_run_date: str | None = None
    run_count_12m: int = 0
    avg_runtime_sec: float = 0.0
    downstream_reads_12m: int | None = None
    is_regulatory_hold: bool = False
    scheduler_job_name: str = ""
    notes: str = ""


class PruneDecision(str, Enum):
    """Forensic pruning verdict for a SAS migration unit."""

    KEEP_ACTIVE = "keep_active"
    RETIRE_DEAD = "retire_dead"
    RETIRE_DUPLICATE = "retire_duplicate"
    RETIRE_ORPHAN_SINK = "retire_orphan_sink"
    ARCHIVE_REGULATORY_HOLD = "archive_regulatory_hold"


class PruneUnitVerdict(BaseModel):
    """Per-script forensic pruning decision with full dependency & cost evidence."""

    unit_id: str
    source_path: str
    wave_index: int = 0
    decision: PruneDecision
    reason: str
    last_run_date: str | None = None
    days_since_last_run: int | None = None
    run_count_12m: int = 0
    duplicate_of_unit_id: str | None = None
    protected_by_downstream: list[str] = Field(default_factory=list)
    estimated_cost_saved_usd: float = 0.0


class PruneReport(BaseModel):
    """Estate-wide Kill-Before-Convert Forensic Pruning report."""

    project_name: str
    as_of_date: str
    inactivity_threshold_days: int = 365
    cost_per_unit_usd: float = 5000.0
    total_units: int = 0
    keep_count: int = 0
    retire_dead_count: int = 0
    retire_duplicate_count: int = 0
    retire_orphan_count: int = 0
    archive_hold_count: int = 0
    prunable_percentage: float = 0.0
    estimated_total_savings_usd: float = 0.0
    verdicts: list[PruneUnitVerdict] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# v0.6.0 Deterministic SAS Pre-Compiler & Agent-to-Deterministic Rule Distillation
# ---------------------------------------------------------------------------


class PrecompileResult(BaseModel):
    """Outcome of attempting zero-token deterministic compilation on a SAS unit."""

    unit_id: str
    source_path: str
    compiled_deterministically: bool = False
    patterns_compiled: list[str] = Field(default_factory=list)
    unsupported_constructs: list[str] = Field(default_factory=list)
    code: str = ""
    extracted_formats: dict[str, dict[str, str]] = Field(default_factory=dict)
    estimated_tokens_saved: int = 0
    summary: str = ""


class DistilledRule(BaseModel):
    """Reusable enterprise SAS translation rule or helper distilled from a verified fix."""

    rule_id: str
    hazard_code: str = "ENTERPRISE_PATTERN"
    title: str
    semantic_invariant: str
    helper_name: str = ""
    helper_code: str = ""
    source_unit_id: str = ""
    reuse_count: int = 0
    created_at: datetime = Field(default_factory=utc_now)


# ---------------------------------------------------------------------------
# v0.7.0 Individual Self-Service Databricks Notebook Mode & SAS EG (.egp) Models
# ---------------------------------------------------------------------------


class EGPProgramNode(BaseModel):
    """Single SAS program node extracted from a SAS Enterprise Guide (.egp) project."""

    program_id: str
    label: str
    process_flow: str = "Process Flow"
    order_index: int = 0
    relative_filename: str = ""
    code: str = ""
    dependencies: list[str] = Field(default_factory=list)


class EGPExtractionResult(BaseModel):
    """Result of unpacking a SAS Enterprise Guide (.egp) archive into ordered SAS scripts."""

    egp_path: str
    project_name: str
    extracted_dir: str = ""
    programs: list[EGPProgramNode] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class SelfServiceReceipt(BaseModel):
    """Privacy-preserving, zero-code governance receipt for self-service analyst migrations.

    Contains ONLY metadata (table references, parity status, hazard codes, SHA-256 hash)
    so central teams can track SAS server decommission progress without ever seeing or
    collecting the analyst's private SAS source code.
    """

    receipt_id: str
    user_id: str = "anonymous"
    source_name: str
    source_kind: str = Field(
        default="sas_file",
        description="'inline_sas', 'sas_file', or 'egp_project'",
    )
    source_hash_sha256: str
    legacy_tables_read: list[str] = Field(default_factory=list)
    legacy_tables_written: list[str] = Field(default_factory=list)
    resolved_uc_tables: dict[str, str] = Field(default_factory=dict)
    compiled_deterministically: bool = False
    llm_provider_used: str = "none"
    parity_passed: bool | None = None
    parity_score: float | None = None
    hazard_codes: list[str] = Field(default_factory=list)
    recorded_at: datetime = Field(default_factory=utc_now)


class NotebookConversionResult(BaseModel):
    """End-to-end result of converting a SAS script or .egp program in Self-Service Notebook Mode."""

    source_name: str
    source_kind: str = "sas_file"
    compiled_deterministically: bool = False
    llm_provider_used: str = "none"
    patterns_compiled: list[str] = Field(default_factory=list)
    notebook_format: str = "databricks_py"
    notebook_path: str = ""
    notebook_source: str = ""
    python_code: str = ""
    legacy_tables_read: list[str] = Field(default_factory=list)
    legacy_tables_written: list[str] = Field(default_factory=list)
    resolved_uc_tables: dict[str, str] = Field(default_factory=dict)
    unresolved_tables: list[str] = Field(default_factory=list)
    hazards: list[SemanticHazard] = Field(default_factory=list)
    parity_certificates: list[ParityCertificate] = Field(default_factory=list)
    parity_passed: bool | None = None
    receipt: SelfServiceReceipt | None = None
    html_card: str = ""
    warnings: list[str] = Field(default_factory=list)

    def _repr_html_(self) -> str:
        """Auto-render interactive parity scorecard inside Jupyter & Databricks notebooks."""
        return self.html_card


# ---------------------------------------------------------------------------
# v0.8.0 Tier-C Statistical Parity & SR 11-7 / SOX / FDA Compliance Dossier
# ---------------------------------------------------------------------------


class StatParityMetricResult(BaseModel):
    """Single statistical equivalence test result (KS, PSI, quantile band, AUC, RMSE, Spearman)."""

    column: str
    metric_kind: str = Field(
        description="'ks_test', 'psi', 'quantile_band', 'roc_auc_delta', 'rmse', 'spearman_rho', or 'parameter_tolerance'"
    )
    statistic: float
    p_value: float | None = None
    threshold: float
    passed: bool
    details: dict[str, Any] = Field(default_factory=dict)
    note: str = ""


class StatisticalParityCertificate(BaseModel):
    """Cryptographically sealed Tier-C statistical equivalence certificate for SAS stat PROCs."""

    certificate_id: str
    unit_id: str
    dataset_name: str
    proc_family: str = "GENERIC_STAT"
    verified_at: datetime = Field(default_factory=utc_now)
    passed: bool
    overall_score: float = Field(ge=0.0, le=1.0)
    legacy_row_count: int = 0
    target_row_count: int = 0
    columns_evaluated: list[str] = Field(default_factory=list)
    metrics: list[StatParityMetricResult] = Field(default_factory=list)
    auc_legacy: float | None = None
    auc_target: float | None = None
    auc_delta: float | None = None
    rmse: float | None = None
    mean_abs_diff: float | None = None
    max_abs_diff: float | None = None
    rank_correlation: float | None = None
    certificate_sha256: str = ""
    diagnostic_summary: str = ""


class ComplianceFramework(str, Enum):
    """Supported regulatory audit dossier frameworks."""

    SR_11_7 = "SR_11_7"
    SOX_404 = "SOX_404"
    FDA_21_CFR_11 = "FDA_21_CFR_11"
    GENERAL_AUDIT = "GENERAL_AUDIT"


class ComplianceControlCheck(BaseModel):
    """Single regulatory control evaluation backed by cryptographic StrataShift evidence."""

    control_id: str
    framework: ComplianceFramework
    title: str
    status: str = Field(description="'PASS', 'WARN', or 'FAIL'")
    evidence_count: int = 0
    summary: str = ""


class ComplianceDossier(BaseModel):
    """One-click regulator-ready migration evidence dossier with SHA-256 integrity seal."""

    dossier_id: str
    project_name: str
    framework: ComplianceFramework
    generated_at: datetime = Field(default_factory=utc_now)
    generated_by: str = "stratashift"
    overall_readiness: str = Field(
        description="'AUDIT_READY', 'CONDITIONAL_WAIVERS', or 'ACTION_REQUIRED'"
    )
    controls: list[ComplianceControlCheck] = Field(default_factory=list)
    total_units: int = 0
    verified_units: int = 0
    deterministic_parity_certs: int = 0
    deterministic_parity_passed: int = 0
    statistical_parity_certs: int = 0
    statistical_parity_passed: int = 0
    signed_waivers: int = 0
    shadow_burn_in_runs: int = 0
    shadow_circuit_breaker_events: int = 0
    root_sources_cataloged: int = 0
    table_registry_entries: int = 0
    distilled_rules: int = 0
    self_service_receipts: int = 0
    manifest_sha256: str = ""
    artifacts: dict[str, str] = Field(default_factory=dict)


# ---------------------------------------------------------------------------
# v0.9.0 Dual-Mode Scheduler-Agnostic Orchestration Bridge Models
# ---------------------------------------------------------------------------


class SchedulerPlatform(str, Enum):
    """Supported enterprise job schedulers & universal schedule manifest format."""

    AUTOSYS = "autosys"
    CONTROLM = "controlm"
    CRONTAB = "crontab"
    WINDOWS_TASK_SCHEDULER = "windows_task_scheduler"
    SAS_LSF = "sas_lsf"
    AIRFLOW = "airflow"
    UNIVERSAL_MANIFEST = "universal_manifest"


class OrchestrationMode(str, Enum):
    """Target orchestration strategy for migrated SAS cohorts."""

    MIGRATE_TO_DABS = "migrate_to_dabs"
    EXTERNAL_COEXISTENCE = "external_coexistence"
    BOTH = "both"


class SchedulerFileWatcher(BaseModel):
    """Legacy file watcher / arrival trigger mapped to a Unity Catalog Volume arrival trigger."""

    watch_path: str
    uc_volume_path: str = ""
    min_wait_seconds: int = 0


class SchedulerJob(BaseModel):
    """Canonical scheduler-agnostic job definition in StrataShift's SchedulerGraph IR."""

    job_id: str
    name: str
    platform: SchedulerPlatform
    box_or_folder: str = ""
    job_type: str = Field(
        default="command",
        description="'command', 'box', or 'file_watcher'",
    )
    command: str = ""
    sas_script_hint: str = ""
    matched_unit_id: str | None = None
    dependencies: list[str] = Field(default_factory=list)
    cron_expression: str = ""
    business_calendar: str = ""
    timezone: str = "UTC"
    file_watcher: SchedulerFileWatcher | None = None
    max_retries: int = 2
    owner: str = ""
    sla_minutes: int | None = None
    notes: str = ""


class SchedulerGraph(BaseModel):
    """Normalized enterprise schedule DAG parsed from any supported scheduler export."""

    source_path: str
    platform: SchedulerPlatform
    project_name: str = "enterprise-migration"
    jobs: list[SchedulerJob] = Field(default_factory=list)
    calendars: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class OrchestrationBridgeReport(BaseModel):
    """Summary of generated Serverless DABs workflows and/or external coexistence triggers."""

    project_name: str
    source_platform: SchedulerPlatform
    mode: OrchestrationMode
    total_jobs: int = 0
    command_jobs: int = 0
    file_watcher_jobs: int = 0
    matched_sas_units: int = 0
    dabs_bundle_path: str = ""
    coexistence_dir: str = ""
    generated_files: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Process-Owner UAT Sign-Off & Self-Reproducibility Pack Models
# ---------------------------------------------------------------------------


class UATCertificateEntry(BaseModel):
    """Process-owner UAT card pairing a sealed parity certificate with runnable reproduction steps."""

    kind: str = Field(description="'deterministic' or 'statistical'")
    certificate_id: str
    unit_id: str
    dataset_name: str
    proc_family: str = ""
    cohort: str = "unassigned"
    owner: str = ""
    passed: bool
    overall_score: float = Field(ge=0.0, le=1.0)
    verified_at: datetime = Field(default_factory=utc_now)
    legacy_row_count: int = 0
    target_row_count: int = 0
    mismatched_cell_count: int = 0
    waived_cell_count: int = 0
    sas_source_table: str = ""
    databricks_target_table: str = ""
    routing_view_name: str = ""
    key_columns: list[str] = Field(default_factory=list)
    compare_columns: list[str] = Field(default_factory=list)
    numeric_columns: list[str] = Field(default_factory=list)
    certificate_sha256: str = ""
    diagnostic_summary: str = ""
    reproduce_databricks_sql: str = ""
    reproduce_cli_cmd: str = ""
    column_profiles: list[dict[str, Any]] = Field(default_factory=list)
    stat_metrics: list[dict[str, Any]] = Field(default_factory=list)
    waivers: list[dict[str, Any]] = Field(default_factory=list)
    diff_samples: list[dict[str, Any]] = Field(default_factory=list)


class UATPackReport(BaseModel):
    """Self-contained Process-Owner UAT Sign-Off & Self-Reproducibility Pack summary."""

    pack_id: str
    project_name: str
    scope_label: str
    generated_at: datetime = Field(default_factory=utc_now)
    total_certificates: int = 0
    passed_certificates: int = 0
    failed_certificates: int = 0
    waived_certificates: int = 0
    statistical_certificates: int = 0
    entries: list[UATCertificateEntry] = Field(default_factory=list)
    artifacts: dict[str, str] = Field(default_factory=dict)
