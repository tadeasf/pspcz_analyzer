"""Defaults of config.py that depend on other settings."""

import os
import subprocess
import sys

import pytest


@pytest.mark.parametrize(
    ("value", "base_url", "expected"),
    [
        ("", "http://llm.example/v1/", "0"),
        ("1", "http://llm.example/v1/", "1"),
        ("", "https://api.openai.com/v1", ""),
        ("0", "https://api.openai.com/v1", "0"),
    ],
)
def test_thinking_is_off_unless_asked_for(value: str, base_url: str, expected: str) -> None:
    # config.py reads the environment on import, so each case needs its own process;
    # an empty value also keeps a developer's .env from filling it in
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from pspcz_analyzer.config import LLM_ENABLE_THINKING as v; print(v)",
        ],
        env={**os.environ, "LLM_ENABLE_THINKING": value, "OPENAI_BASE_URL": base_url},
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == expected
