# Contributing to StrataShift

Thank you for helping build an open, verifiable standard for autonomous enterprise data platform migrations!

## Adding a New Source Platform Plugin

Implement `SourcePlugin` in `src/stratashift/plugins/<platform>_plugin.py`:

```python
from pathlib import Path
from stratashift.models import MigrationUnit
from stratashift.plugins.base import SourcePlugin, registry


class TeradataSourcePlugin(SourcePlugin):
    name = "teradata"
    file_extensions = (".bteq", ".sql")

    def discover(self, source_dir: Path) -> list[MigrationUnit]:
        # Parse BTEQ/SQL files, extract inputs_read, outputs_written, and SemanticHazards
        ...

registry.register_source(TeradataSourcePlugin())
```

## Adding a New Target Platform Plugin

Implement `TargetPlugin` in `src/stratashift/plugins/<target>_plugin.py` with:
- `render_target_guidelines(config)` — platform idioms injected into Hydrogen worker prompts.
- `emit_orchestration_bundle(plan, contract, config, output_dir)` — e.g., dbt project, Airflow DAG, Snowflake Tasks, or Databricks Asset Bundle.

## Development Workflow

```bash
pip install -e ".[dev]"
ruff check src tests
pytest -v
```

Please include unit tests for any new parser rules, semantic hazard detectors, or parity normalizations.
