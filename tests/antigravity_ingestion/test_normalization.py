"""Tests for model and token normalization functions."""

from __future__ import annotations

from pathlib import Path

import pytest

from coding_agent_usage_monitors.antigravity_token_usage.ingestion.errors import InvalidDataError
from coding_agent_usage_monitors.antigravity_token_usage.ingestion.parser import (
    BASE_ALIASES,
    normalize_tokens,
    NUMERIC_MODEL_MAP,
    resolve_model_code,
    resolve_numeric_model_id,
    normalize_antigravity_model,
)


def test_numeric_model_id_mapping_and_fallbacks() -> None:
    """Cover every listed numeric model ID and fallbacks."""
    for model_id, expected_code in NUMERIC_MODEL_MAP.items():
        assert resolve_numeric_model_id(model_id) == expected_code

    # Unlisted below 1000
    assert resolve_numeric_model_id(999) == "antigravity-model-999"
    assert resolve_numeric_model_id(50) == "antigravity-model-50"

    # Unlisted >= 1000
    assert resolve_numeric_model_id(1071) == "gemini-3.6-flash-high"
    assert resolve_numeric_model_id(1084) == "model_placeholder_m84"


def test_placeholder_1000_rule_and_placeholder_aliases() -> None:
    """Verify unlisted >= 1000 maps to placeholder which then normalizes via base aliases."""
    # Model ID 1084 -> model_placeholder_m84 -> gemini-3-flash-preview
    placeholder_name = resolve_numeric_model_id(1084)
    assert placeholder_name == "model_placeholder_m84"
    assert normalize_antigravity_model(placeholder_name) == "gemini-3-flash-preview"

    # Verify placeholder aliases for m198, m322, m427/m437/m438, m461-m468, m525-m528, m532-m535, m537, m556-m559, and m668
    assert normalize_antigravity_model("model_placeholder_m198") == "gemini-3.5-flash-lite"
    assert normalize_antigravity_model("model_placeholder_m322") == "gemini-3.8-flash-tiered"
    assert normalize_antigravity_model("model_placeholder_m427") == "gemini-4-carbon-high"
    assert normalize_antigravity_model("model_placeholder_m437") == "gemini-4-carbon-medium"
    assert normalize_antigravity_model("model_placeholder_m438") == "gemini-4-carbon-low"
    assert normalize_antigravity_model("model_placeholder_m461") == "gemini-4-hydrogen-high"
    assert normalize_antigravity_model("model_placeholder_m462") == "gemini-4-hydrogen-medium"
    assert normalize_antigravity_model("model_placeholder_m463") == "gemini-4-hydrogen-low"
    assert normalize_antigravity_model("model_placeholder_m464") == "gemini-4-hydrogen-xhigh"
    assert normalize_antigravity_model("model_placeholder_m465") == "gemini-4-neon-low"
    assert normalize_antigravity_model("model_placeholder_m466") == "gemini-4-neon-medium"
    assert normalize_antigravity_model("model_placeholder_m467") == "gemini-4-neon-high"
    assert normalize_antigravity_model("model_placeholder_m468") == "gemini-4-neon-xhigh"
    assert normalize_antigravity_model("model_placeholder_m525") == "gemini-4-hydrogen-high"
    assert normalize_antigravity_model("model_placeholder_m526") == "gemini-4-hydrogen-medium"
    assert normalize_antigravity_model("model_placeholder_m527") == "gemini-4-hydrogen-low"
    assert normalize_antigravity_model("model_placeholder_m528") == "gemini-4-hydrogen-xhigh"
    assert normalize_antigravity_model("model_placeholder_m532") == "gemini-4-neon-high"
    assert normalize_antigravity_model("model_placeholder_m533") == "gemini-4-neon-medium"
    assert normalize_antigravity_model("model_placeholder_m534") == "gemini-4-neon-low"
    assert normalize_antigravity_model("model_placeholder_m535") == "gemini-4-neon-xhigh"
    assert normalize_antigravity_model("model_placeholder_m537") == "gemini-pro-orchestrator-neon"
    assert normalize_antigravity_model("model_placeholder_m556") == "gemini-4-helium-high"
    assert normalize_antigravity_model("model_placeholder_m557") == "gemini-4-helium-medium"
    assert normalize_antigravity_model("model_placeholder_m558") == "gemini-4-helium-low"
    assert normalize_antigravity_model("model_placeholder_m559") == "gemini-4-helium-xhigh"
    assert normalize_antigravity_model("model_placeholder_m668") == "gemini-pro-orchestrator-g1-pro"
    assert normalize_antigravity_model("Gemini 3.5 Flash Lite") == "gemini-3.5-flash-lite"
    assert normalize_antigravity_model("gemini-3.8-flash-tiered") == "gemini-3.8-flash-tiered"
    assert normalize_antigravity_model("Orchestrator (Argon)") == "gemini-pro-orchestrator-g1-pro"
    assert normalize_antigravity_model("Orchestrator (Neon)") == "gemini-pro-orchestrator-neon"


def test_gemini_internal_model_fallback() -> None:
    """Verify gemini-internal-model fallback when no model sources resolve."""
    code = resolve_model_code(
        usage_model_id=None,
        raw_model_name=None,
        meta_model_id=None,
        inherited_model=None,
    )
    assert code == "gemini-internal-model"


def test_candidate_usage_model_id_overrides_raw_name() -> None:
    """Verify candidate ModelUsage.model_id overrides raw model string."""
    # Model ID 312 -> gemini-2.5-flash
    code = resolve_model_code(
        usage_model_id=312,
        raw_model_name="claude-3-opus",
        meta_model_id=290,
        inherited_model="gemini-3-pro",
    )
    assert code == "gemini-2.5-flash"


def test_parenthesized_effort_aliases() -> None:
    """Verify parenthesized effort aliases for Gemini Flash/Argon/Hydrogen/Carbon/Neon/Helium and Claude 5.5."""
    assert normalize_antigravity_model("gemini 3.6 flash (high)") == "gemini-3.6-flash-high"
    assert normalize_antigravity_model("Gemini 3.7 Flash (Medium)") == "gemini-3.7-flash-medium"
    assert normalize_antigravity_model("GEMINI 3.8 FLASH (LOW)") == "gemini-3.8-flash-low"
    assert normalize_antigravity_model("Gemini 4 Argon (High)") == "gemini-4-argon-high"
    assert normalize_antigravity_model("Gemini 4 Argon (Medium)") == "gemini-4-argon-medium"
    assert normalize_antigravity_model("Gemini 4 Argon (Low)") == "gemini-4-argon-low"
    assert normalize_antigravity_model("Gemini 4 Hydrogen (XHigh)") == "gemini-4-hydrogen-xhigh"
    assert normalize_antigravity_model("Gemini 4 Hydrogen (High)") == "gemini-4-hydrogen-high"
    assert normalize_antigravity_model("Gemini 4 Hydrogen (Medium)") == "gemini-4-hydrogen-medium"
    assert normalize_antigravity_model("Gemini 4 Hydrogen (Low)") == "gemini-4-hydrogen-low"
    assert normalize_antigravity_model("Gemini 4 Carbon (High)") == "gemini-4-carbon-high"
    assert normalize_antigravity_model("Gemini 4 Carbon (Medium)") == "gemini-4-carbon-medium"
    assert normalize_antigravity_model("Gemini 4 Carbon (Low)") == "gemini-4-carbon-low"
    assert normalize_antigravity_model("Gemini 4 Neon (XHigh)") == "gemini-4-neon-xhigh"
    assert normalize_antigravity_model("Gemini 4 Neon (High)") == "gemini-4-neon-high"
    assert normalize_antigravity_model("Gemini 4 Neon (Medium)") == "gemini-4-neon-medium"
    assert normalize_antigravity_model("Gemini 4 Neon (Low)") == "gemini-4-neon-low"
    assert normalize_antigravity_model("Gemini 4 Helium (XHigh)") == "gemini-4-helium-xhigh"
    assert normalize_antigravity_model("Gemini 4 Helium (High)") == "gemini-4-helium-high"
    assert normalize_antigravity_model("Gemini 4 Helium (Medium)") == "gemini-4-helium-medium"
    assert normalize_antigravity_model("Gemini 4 Helium (Low)") == "gemini-4-helium-low"
    assert normalize_antigravity_model("Gemini Helium (XHigh)") == "gemini-4-helium-xhigh"
    assert normalize_antigravity_model("Gemini Helium (High)") == "gemini-4-helium-high"
    assert normalize_antigravity_model("Gemini Helium (Medium)") == "gemini-4-helium-medium"
    assert normalize_antigravity_model("Gemini Helium (Low)") == "gemini-4-helium-low"
    assert normalize_antigravity_model("Claude Opus 5.5 (Low)") == "claude-opus-5-5-low"
    assert normalize_antigravity_model("Claude Opus 5.5 (Max)") == "claude-opus-5-5-max"
    assert normalize_antigravity_model("Claude Sonnet 5.5 (Medium)") == "claude-sonnet-5-5-medium"
    assert normalize_antigravity_model("Claude Sonnet 5.5 (High)") == "claude-sonnet-5-5-high"


def test_base_aliases_coverage() -> None:
    """Verify every base alias in BASE_ALIASES normalizes correctly."""
    for raw_alias, expected in BASE_ALIASES.items():
        assert normalize_antigravity_model(raw_alias) == expected
    assert normalize_antigravity_model("gemini-3.8-flash-n") == "gemini-3.8-flash"
    assert normalize_antigravity_model("gemini-4-argon-trial") == "gemini-4-argon"
    assert normalize_antigravity_model("Gemini Helium Thinking") == "gemini-4-helium"
    assert normalize_antigravity_model("gemini-helium-thinking") == "gemini-4-helium"


def test_recognized_family_fallback_and_unrecognized_preservation() -> None:
    """Verify space replacement for gemini/claude/gpt families, and original case for unrecognized."""
    # Recognized family with spaces
    assert normalize_antigravity_model("gemini 4 flash custom") == "gemini-4-flash-custom"
    assert normalize_antigravity_model("claude 4 sonnet custom") == "claude-4-sonnet-custom"
    assert normalize_antigravity_model("gpt 5 turbo") == "gpt-5-turbo"

    # Unrecognized family -> preserved trimmed original
    assert normalize_antigravity_model("  Custom-LLM-Model v1.0  ") == "Custom-LLM-Model v1.0"
    assert normalize_antigravity_model("llama-3-70b-instruct") == "llama-3-70b-instruct"


def test_token_reconciliation_and_totals() -> None:
    """Verify total output / output / reasoning reconciliation and total token calculation."""
    # Case 1: total_output = 100, visible_output = 70, reasoning = 40 (sum = 110 > total_output)
    # total_output_tokens -> max(100, 110) = 110
    # output_tokens -> max(70, 110 - 40) = 70
    # reasoning_tokens -> max(40, 110 - 70) = 40
    # total_tokens -> 10 (input) + 5 (c_create) + 2 (c_read) + 110 = 127
    _inp, out, reas, tot_out, _c_create, _c_read, tot = normalize_tokens(
        raw_input=10,
        raw_visible_output=70,
        raw_reasoning=40,
        raw_total_output=100,
        raw_cache_creation=5,
        raw_cache_read=2,
        database_path=Path("/tmp/dummy.db"),
        table="gen_metadata",
        row_idx=0,
    )
    assert tot_out == 110
    assert out == 70
    assert reas == 40
    assert tot == 127


def test_negative_token_counter_raises_invalid_data_error() -> None:
    """Verify negative raw token counter raises InvalidDataError."""
    with pytest.raises(InvalidDataError, match="Negative token counter"):
        normalize_tokens(
            raw_input=-1,
            raw_visible_output=0,
            raw_reasoning=0,
            raw_total_output=0,
            raw_cache_creation=0,
            raw_cache_read=0,
            database_path=Path("/tmp/dummy.db"),
            table="gen_metadata",
            row_idx=0,
        )
