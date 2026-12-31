"""Rolling 24-hour rainfall totals for forecasts and for observed estimates.

All times are timezone-aware UTC. A window is reported only when both of its
ends are present in the data; nothing is interpolated across a gap.
"""
from __future__ import annotations

import pandas as pd

WINDOW_HOURS = 24
_KEYS = ["site_id", "model", "member", "run_time"]


def forecast_rolling_24h(forecast: pd.DataFrame) -> pd.DataFrame:
    """24-hour totals from run-accumulated forecast rainfall.

    Args:
        forecast: archive rows with ``site_id, model, member, run_time, step_h,
            tp_mm_since_run_start`` (mm accumulated since the start of the run).

    Returns:
        One row per window with ``window_start, window_end, rain_mm_24h``. The
        total is the accumulation at ``step_h`` minus the accumulation at
        ``step_h - 24`` (zero at step 0). A window is dropped if either end is
        absent or missing. Decoding noise below zero is clipped to zero.
    """
    cols = _KEYS + ["step_h", "tp_mm_since_run_start"]
    data = forecast[cols].dropna(subset=["tp_mm_since_run_start"])
    zero = data[_KEYS].drop_duplicates().assign(step_h=0, tp_mm_since_run_start=0.0)
    data = pd.concat([data[data["step_h"] != 0], zero], ignore_index=True)
    earlier = data.rename(columns={"tp_mm_since_run_start": "mm_at_start"})
    earlier = earlier.assign(step_h=earlier["step_h"] + WINDOW_HOURS)
    out = data.merge(earlier, on=_KEYS + ["step_h"], how="inner")
    out["rain_mm_24h"] = (out["tp_mm_since_run_start"] - out["mm_at_start"]).clip(lower=0.0)
    out["window_end"] = out["run_time"] + pd.to_timedelta(out["step_h"], unit="h")
    out["window_start"] = out["window_end"] - pd.Timedelta(hours=WINDOW_HOURS)
    out = out[_KEYS + ["window_start", "window_end", "rain_mm_24h"]]
    return out.sort_values(_KEYS + ["window_start"]).reset_index(drop=True)


def observed_rolling_24h(hourly: pd.DataFrame) -> pd.DataFrame:
    """24-hour totals ending at every hour from hourly observed estimates.

    Args:
        hourly: rows with ``site_id, interval_start, interval_end, rain_mm`` where
            every interval is one hour long.

    Returns:
        ``site_id, window_start, window_end, rain_mm_24h``. A window with any
        missing or absent hour is omitted, never summed short.
    """
    span = hourly["interval_end"] - hourly["interval_start"]
    if not (span == pd.Timedelta(hours=1)).all():
        raise ValueError("observed_rolling_24h needs one-hour intervals")
    frames = []
    for site_id, group in hourly.groupby("site_id"):
        series = group.set_index("interval_end")["rain_mm"].sort_index()
        if series.index.has_duplicates:
            raise ValueError(f"Duplicate observed hours for site {site_id}")
        full = series.reindex(pd.date_range(series.index.min(), series.index.max(), freq="h"))
        total = full.rolling(WINDOW_HOURS, min_periods=WINDOW_HOURS).sum().dropna()
        frames.append(pd.DataFrame({"site_id": site_id, "window_end": total.index, "rain_mm_24h": total.values}))
    out = pd.concat(frames, ignore_index=True)
    out["window_start"] = out["window_end"] - pd.Timedelta(hours=WINDOW_HOURS)
    return out[["site_id", "window_start", "window_end", "rain_mm_24h"]]


def accumulation_from_messages(messages: pd.DataFrame) -> pd.DataFrame:
    """Rain accumulated since run start from GRIB accumulation messages (GFS/GEFS style).

    Args:
        messages: rows with ``site_id, model, member, run_time, start_step, end_step, value``
            where ``value`` (mm, i.e. kg m**-2) covers ``(start_step, end_step]``. Messages that
            start at 0 are already run-accumulated (GFS); others are intervals (GEFS resets
            every 6 hours) and are chained onto the accumulation at their start step.

    Returns:
        Rows with ``site_id, model, member, run_time, step_h, tp_mm_since_run_start``, the
        input shape of :func:`forecast_rolling_24h`. A step is omitted when its chain is broken
        (the accumulation at the interval's start is unknown) or its value is missing.
    """
    out = []
    for keys, grp in messages.groupby(_KEYS, sort=False):
        cum = {0: 0.0}
        for m in grp.sort_values(["end_step", "start_step"]).itertuples():
            if m.end_step in cum or pd.isna(m.value) or m.start_step not in cum:
                continue
            cum[int(m.end_step)] = cum[int(m.start_step)] + float(m.value)
        out += [dict(zip(_KEYS, keys), step_h=step, tp_mm_since_run_start=v) for step, v in cum.items() if step > 0]
    cols = _KEYS + ["step_h", "tp_mm_since_run_start"]
    return pd.DataFrame(out, columns=cols).sort_values(_KEYS + ["step_h"]).reset_index(drop=True)
