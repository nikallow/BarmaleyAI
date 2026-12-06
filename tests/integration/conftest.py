import os

import pytest


@pytest.fixture
def sandbox_image() -> str:
    return os.environ.get("TEST_SANDBOX_IMAGE", "barmaley-sandbox:latest")
