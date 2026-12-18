import os
import pytest

from src.database import db_manager

# Tests exercise simulated events on purpose; production never sets MOCK_EVENTS.
os.environ.setdefault("MOCK_EVENTS", "1")


@pytest.fixture(autouse=True)
def reset_user_service_credentials():
    db_manager.allow_ephemeral_publish_audit = True
    db_manager._memory_user_credentials.clear()
    yield
    db_manager.allow_ephemeral_publish_audit = False
    db_manager._memory_user_credentials.clear()
