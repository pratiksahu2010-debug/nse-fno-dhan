"""Shared, defensive normalization for Kotak Neo quote responses."""
from __future__ import annotations

from collections.abc import Mapping


def quote_rows(response, *, context="Kotak quotes") -> list[dict]:
    """Return quote rows from the SDK's list response or known wrapper shapes.

    Kotak's SDK normally returns a list. Error responses can be dictionaries,
    and must be surfaced with their broker message instead of being iterated as
    if they were quote rows.
    """
    if isinstance(response, list):
        rows = response
    elif isinstance(response, Mapping):
        fault = response.get("fault")
        if isinstance(fault, Mapping):
            detail = fault.get("description") or fault.get("message") or fault.get("code")
            raise RuntimeError(f"{context} API error: {detail or 'unknown broker error'}")
        if response.get("Error") or response.get("Error Message"):
            detail = response.get("Error") or response.get("Error Message")
            raise RuntimeError(f"{context} API error: {str(detail)[:300]}")
        rows = None
        for key in ("data", "quotes", "result", "results"):
            value = response.get(key)
            if isinstance(value, list):
                rows = value
                break
            if isinstance(value, Mapping):
                for nested_key in ("quotes", "data", "result", "results"):
                    nested = value.get(nested_key)
                    if isinstance(nested, list):
                        rows = nested
                        break
                if rows is not None:
                    break
        if rows is None:
            raise RuntimeError(
                f"{context} returned an unrecognized object response "
                f"(keys={','.join(map(str, list(response.keys())[:12]))})"
            )
    else:
        raise RuntimeError(f"{context} returned {type(response).__name__}, expected quote rows")
    if any(not isinstance(row, Mapping) for row in rows):
        raise RuntimeError(f"{context} returned a quote list containing non-object rows")
    return [dict(row) for row in rows]
