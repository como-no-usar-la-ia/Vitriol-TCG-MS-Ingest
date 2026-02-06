"""Fixtures for integration tests."""

import pytest


@pytest.fixture
def integration_db_session(db_session):
    """Alias for db_session to match integration test naming."""
    return db_session
