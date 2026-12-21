"""Shared code for all tests."""

import pytest
import streamlit as st


@pytest.fixture(autouse=True)
def _clear_caches() -> None:
    """Keep the pages' cached DB reads from leaking between tests."""
    st.cache_data.clear()
