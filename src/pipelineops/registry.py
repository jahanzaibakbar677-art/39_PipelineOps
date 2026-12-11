"""Discovers and loads the sample workflow modules shipped in ``workflows/``.

Each module in the project's top-level ``workflows/`` directory is
expected to expose a ``build_workflow() -> Workflow`` function. This
keeps workflow *definitions* (sample, user-authored DAGs) decoupled from
the orchestration *engine* in ``pipelineops``.
"""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

from pipelineops.models import Workflow

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
WORKFLOWS_DIR = PROJECT_ROOT / "workflows"

# Registered by module name (without .py); add new sample workflows here.
_WORKFLOW_MODULES = ["retail_etl", "reporting"]


def _ensure_importable() -> None:
    workflows_path = str(WORKFLOWS_DIR)
    if workflows_path not in sys.path:
        sys.path.insert(0, workflows_path)


def available_workflow_ids() -> list[str]:
    return list(_WORKFLOW_MODULES)


def load_workflow(workflow_id: str) -> Workflow:
    if workflow_id not in _WORKFLOW_MODULES:
        raise KeyError(
            f"Unknown workflow '{workflow_id}'. Available: {', '.join(_WORKFLOW_MODULES)}"
        )
    _ensure_importable()
    module = importlib.import_module(workflow_id)
    return module.build_workflow()


def load_all_workflows() -> dict[str, Workflow]:
    return {wid: load_workflow(wid) for wid in _WORKFLOW_MODULES}
