import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "workflows"))

from pipelineops.persistence import Store  # noqa: E402


@pytest.fixture
def tmp_store(tmp_path):
    store = Store(tmp_path / "test.db")
    yield store
    store.close()
