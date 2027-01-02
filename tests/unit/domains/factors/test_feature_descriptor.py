"""Tests for Feature Descriptor — build_feature_descriptor and build_prompt_context."""
from unittest.mock import patch

from app.domains.factors.feature_descriptor import (
    _CATEGORY_DESCRIPTIONS,
    _PROMPT_CONTEXT_FIELD_SAMPLE_LIMIT,
    build_feature_descriptor,
    build_prompt_context,
    build_seed_prompt_context,
)
from app.infrastructure.qlib.extra_columns import (
    EVENT_PIT_COLUMNS,
    EXTRA_DAILY_COLUMNS,
    FINANCIAL_COLUMNS,
)


MOCK_SUMMARY = {
    "categories": {
        "price": ["close", "open", "high", "low"],
        "volume": ["vol", "amount"],
        "fundamental": ["pe_ttm", "pb"],
    },
    "total_fields": 8,
    "sources": ["tushare", "akshare"],
}


class TestBuildFeatureDescriptor:

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_returns_descriptor_structure(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        desc = build_feature_descriptor()
        assert "available_features" in desc
        assert "total_fields" in desc
        assert "sources" in desc
        assert desc["total_fields"] == 8
        assert len(desc["sources"]) == 2

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_categories_included(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        desc = build_feature_descriptor()
        features = desc["available_features"]
        assert "price" in features
        assert "volume" in features
        assert "fundamental" in features

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_category_entry_has_fields_and_count(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        desc = build_feature_descriptor()
        price = desc["available_features"]["price"]
        assert "fields" in price
        assert "count" in price
        assert price["count"] == 4
        assert sorted(price["fields"]) == ["close", "high", "low", "open"]

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_descriptions_included_by_default(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        desc = build_feature_descriptor(include_descriptions=True)
        price = desc["available_features"]["price"]
        assert "description" in price
        assert "price" in price["description"].lower()

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_descriptions_excluded(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        desc = build_feature_descriptor(include_descriptions=False)
        price = desc["available_features"]["price"]
        assert "description" not in price

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_empty_catalog(self, mock_summary):
        mock_summary.return_value = {"categories": {}, "total_fields": 0, "sources": []}

        desc = build_feature_descriptor()
        assert desc["total_fields"] == 0
        assert desc["available_features"] == {}

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_fields_are_sorted(self, mock_summary):
        mock_summary.return_value = {
            "categories": {"price": ["high", "close", "open", "low"]},
            "total_fields": 4,
            "sources": ["tushare"],
        }

        desc = build_feature_descriptor()
        fields = desc["available_features"]["price"]["fields"]
        assert fields == sorted(fields)


class TestBuildPromptContext:

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_returns_string(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        ctx = build_prompt_context()
        assert isinstance(ctx, str)
        assert len(ctx) > 0

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_contains_category_names(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        ctx = build_prompt_context()
        assert "price" in ctx
        assert "volume" in ctx
        assert "fundamental" in ctx

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_contains_field_names(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        ctx = build_prompt_context()
        assert "close" in ctx
        assert "vol" in ctx
        assert "pe_ttm" in ctx

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_contains_total_and_sources(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        ctx = build_prompt_context()
        assert "8" in ctx
        assert "tushare" in ctx

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_contains_descriptions(self, mock_summary):
        mock_summary.return_value = MOCK_SUMMARY

        ctx = build_prompt_context()
        # Should contain the description text from _CATEGORY_DESCRIPTIONS
        assert "Description:" in ctx

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_truncates_large_field_lists(self, mock_summary):
        mock_summary.return_value = {
            "categories": {
                "price": [f"field_{index:02d}" for index in range(_PROMPT_CONTEXT_FIELD_SAMPLE_LIMIT + 3)],
            },
            "total_fields": _PROMPT_CONTEXT_FIELD_SAMPLE_LIMIT + 3,
            "sources": ["tushare"],
        }

        ctx = build_prompt_context()

        assert "Sample fields:" in ctx
        assert "Additional fields omitted from prompt: 3" in ctx
        assert f"field_{_PROMPT_CONTEXT_FIELD_SAMPLE_LIMIT - 1:02d}" in ctx
        assert f"field_{_PROMPT_CONTEXT_FIELD_SAMPLE_LIMIT:02d}" not in ctx

    @patch("app.domains.factors.feature_descriptor.get_catalog_summary")
    def test_empty_catalog(self, mock_summary):
        mock_summary.return_value = {"categories": {}, "total_fields": 0, "sources": []}

        ctx = build_prompt_context()
        assert isinstance(ctx, str)
        assert "0" in ctx


class TestCategoryDescriptions:
    """Tests for _CATEGORY_DESCRIPTIONS constant."""

    def test_has_standard_categories(self):
        assert "price" in _CATEGORY_DESCRIPTIONS
        assert "volume" in _CATEGORY_DESCRIPTIONS
        assert "fundamental" in _CATEGORY_DESCRIPTIONS
        assert "flow" in _CATEGORY_DESCRIPTIONS
        assert "margin" in _CATEGORY_DESCRIPTIONS
        assert "dividend" in _CATEGORY_DESCRIPTIONS
        assert "technical" in _CATEGORY_DESCRIPTIONS
        assert "other" in _CATEGORY_DESCRIPTIONS

    def test_descriptions_are_nonempty_strings(self):
        for cat, desc in _CATEGORY_DESCRIPTIONS.items():
            assert isinstance(desc, str), f"{cat} description is not a string"
            assert len(desc) > 5, f"{cat} description is too short"


class TestBuildSeedPromptContext:
    """The LLM prompt must describe the real daily_pv.h5 seed columns."""

    def test_covers_every_seed_column_once(self):
        ctx = build_seed_prompt_context()
        seed_columns = [
            "$open", "$high", "$low", "$close", "$volume", "$vwap",
            *EXTRA_DAILY_COLUMNS,
            *FINANCIAL_COLUMNS,
            *EVENT_PIT_COLUMNS,
        ]
        # 6 price-volume + 77 extended daily (batches 1-3) + 17 fundamentals + 7 event PIT
        assert len(seed_columns) == 83
        listed = [
            col.strip()
            for line in ctx.splitlines()
            if line.strip().startswith("Columns: ")
            for col in line.strip()[len("Columns: "):].split(",")
        ]
        assert len(listed) == len(set(listed)) == 83
        assert sorted(listed) == sorted(seed_columns)
        assert "83 numeric columns" in ctx

    def test_lists_new_batch_fields_in_groups(self):
        ctx = build_seed_prompt_context()
        for field in (
            "tf_macd",
            "tf_atr_pct",
            "kp_lianban",
            "sv_count_60d",
            "rp_amount_60d",
            "sf_unlock_90d",
            "rc_rating_60d",
            "fi_quick_ratio",
            "fi_profit_dedt",
        ):
            assert field in ctx
        assert "Technical indicators (stk_factor_pro, qfq)" in ctx
        assert "Event-flow windows" in ctx
        assert "Point-in-time fundamentals" in ctx

    def test_does_not_advertise_absent_catalog_fields(self):
        ctx = build_seed_prompt_context()
        # Fields from the 840-field catalog that are NOT in the seed frame.
        for absent in ("dividend", "roic", "12m"):
            assert f" {absent}," not in ctx and f"\n  Columns: {absent}" not in ctx
