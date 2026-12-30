from __future__ import annotations

from decimal import Decimal

from observability.models import PriceSchedule


LONG_CONTEXT_THRESHOLD = 272_000

# USD per 1M tokens on the Batch API: input, cached input, cache write (30m), output.
# https://developers.openai.com/api/docs/pricing
_BATCH_RATES = {
    # model: (effective date, up to the threshold, above it)
    "gpt-5.6-luna": (
        "2026-09-03",
        ("0.10", "0.01", "0.125", "0.60"),
        ("0.20", "0.02", "0.25", "0.90"),
    ),
    "gpt-6-luna": (
        "2026-12-23",
        ("0.05", "0.005", "0.0625", "0.25"),
        ("0.10", "0.01", "0.125", "0.375"),
    ),
}


def batch_pricing(model: str, input_tokens: int) -> PriceSchedule:
    """Return the Batch price snapshot of one request; an unpriced model is an error."""
    if input_tokens < 0:
        raise ValueError("input_tokens must not be negative")
    if model not in _BATCH_RATES:
        raise ValueError(f"no Batch price recorded for model: {model}")
    effective_date, standard, long_context = _BATCH_RATES[model]
    is_long = input_tokens > LONG_CONTEXT_THRESHOLD
    rates = long_context if is_long else standard
    input_rate, cached_rate, write_rate, output_rate = map(Decimal, rates)
    return PriceSchedule(
        version=f"{model}-batch-{'long-context-' if is_long else ''}{effective_date}",
        effective_date=effective_date,
        input_per_million=input_rate,
        cached_input_per_million=cached_rate,
        cache_write_per_million=write_rate,
        output_per_million=output_rate,
    )


def gpt_5_6_luna_batch_pricing(input_tokens: int) -> PriceSchedule:
    return batch_pricing("gpt-5.6-luna", input_tokens)
