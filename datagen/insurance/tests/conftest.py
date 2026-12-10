import pytest

from app import connections


@pytest.fixture(autouse=True)
def _environment_settings():
    """Connection overrides are copied onto the global settings object. Put the environment values back after every test,
    so a test that saved an override cannot leak into the next one."""
    yield
    connections.restore_environment()
