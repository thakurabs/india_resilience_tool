"""Small, dependency-light logistic calibration for experimental rainfall replays.

This module fits candidate probabilities. It does not select action thresholds,
certify probability reliability, or change the operational notice rule.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np


def _sigmoid(values: np.ndarray) -> np.ndarray:
    return np.exp(-np.logaddexp(0.0, -values))


@dataclass(frozen=True)
class LogisticCalibration:
    """A ridge-logistic fit with standardisation learned on training rows only."""

    mean: np.ndarray
    scale: np.ndarray
    coefficients: np.ndarray
    ridge: float
    iterations: int
    training_rows: int
    training_events: int

    def predict(self, predictors: np.ndarray) -> np.ndarray:
        """Return candidate exceedance probabilities; reject missing predictors."""
        x = np.asarray(predictors, dtype=float)
        if x.ndim != 2 or x.shape[1] != len(self.mean) or not np.isfinite(x).all():
            raise ValueError("Prediction requires a finite matrix with the fitted predictor columns")
        z = (x - self.mean) / self.scale
        return _sigmoid(self.coefficients[0] + z @ self.coefficients[1:])

    def as_dict(self, names: list[str]) -> dict:
        """Describe the fitted transform and coefficients for reproducible audit."""
        if len(names) != len(self.mean):
            raise ValueError("Predictor names must match the fitted columns")
        return {"predictors": names, "mean": self.mean.tolist(), "scale": self.scale.tolist(),
                "standardised_coefficients": self.coefficients.tolist(), "ridge": self.ridge,
                "iterations": self.iterations, "training_rows": self.training_rows,
                "training_exceedances": self.training_events,
                "status": "candidate probability; reliability must be evaluated out of sample"}


def fit_logistic(predictors: np.ndarray, outcomes: np.ndarray, ridge: float = 1.0,
                 max_iterations: int = 100, tolerance: float = 1e-8) -> LogisticCalibration:
    """Fit L2-regularised binomial logistic regression with damped Newton steps.

    Minimise the sum of binary log losses plus ``ridge/2 * sum(beta[1:]**2)``.
    The intercept is unpenalised. Predictors are standardised using training
    rows, with constant columns assigned unit scale. Finite inputs and both
    outcome classes are required; an unusable training fold must be reported
    as unassessed rather than quietly inventing a fitted probability.
    """
    x, y = np.asarray(predictors, dtype=float), np.asarray(outcomes, dtype=float)
    if (x.ndim != 2 or y.ndim != 1 or len(x) != len(y) or not len(y)
            or x.shape[1] == 0 or not np.isfinite(x).all() or not np.isfinite(y).all()):
        raise ValueError("Training requires nonempty, finite, matching predictor and outcome arrays")
    if not np.isin(y, [0.0, 1.0]).all() or len(np.unique(y)) != 2:
        raise ValueError("Logistic calibration requires both observed outcome classes, encoded 0/1")
    if not np.isfinite(ridge) or ridge <= 0 or max_iterations < 1 or tolerance <= 0:
        raise ValueError("Ridge, iteration limit and convergence tolerance must be positive")
    mean, scale = x.mean(axis=0), x.std(axis=0)
    scale = np.where(scale > 1e-12, scale, 1.0)
    design = np.column_stack([np.ones(len(x)), (x - mean) / scale])
    penalty = np.eye(design.shape[1]) * ridge
    penalty[0, 0] = 0.0
    beta = np.zeros(design.shape[1])
    beta[0] = np.log(y.mean() / (1.0 - y.mean()))

    def objective(value: np.ndarray) -> float:
        eta = design @ value
        return float(np.sum(np.logaddexp(0.0, eta) - y * eta) + 0.5 * value @ penalty @ value)

    for iteration in range(1, max_iterations + 1):
        probability = _sigmoid(design @ beta)
        gradient = design.T @ (probability - y) + penalty @ beta
        hessian = design.T @ (design * (probability * (1.0 - probability))[:, None]) + penalty
        try:
            step = np.linalg.solve(hessian, gradient)
        except np.linalg.LinAlgError as exc:
            raise ValueError("Logistic calibration Hessian is singular") from exc
        old = objective(beta)
        rate = 1.0
        while rate > 1e-10:
            candidate = beta - rate * step
            if objective(candidate) <= old:
                break
            rate *= 0.5
        if rate <= 1e-10:
            raise RuntimeError("Logistic calibration line search did not converge")
        change = float(np.max(np.abs(candidate - beta)))
        beta = candidate
        if change <= tolerance:
            return LogisticCalibration(mean, scale, beta, ridge, iteration, len(y), int(y.sum()))
    raise RuntimeError(f"Logistic calibration did not converge in {max_iterations} iterations")


def probability_scores(outcomes: np.ndarray, probabilities: np.ndarray) -> dict:
    """Score finite paired observations with Brier/log loss and reliability bins.

    Missing predictions are excluded and counted. Exact 0/1 probabilities are
    clipped only for the logarithm; Brier scores use their unmodified values.
    """
    y, p = np.asarray(outcomes, dtype=float), np.asarray(probabilities, dtype=float)
    if y.ndim != 1 or p.shape != y.shape:
        raise ValueError("Scores require matching one-dimensional arrays")
    valid = np.isfinite(y) & np.isfinite(p)
    y, p = y[valid], p[valid]
    if not np.isin(y, [0.0, 1.0]).all() or ((p < 0) | (p > 1)).any():
        raise ValueError("Outcome must be 0/1 and probabilities must be between zero and one")
    if not len(y):
        return {"rows": 0, "missing_rows": int((~valid).sum()), "exceedances": 0,
                "brier": None, "log_loss": None, "reliability": []}
    bounded = np.clip(p, 1e-12, 1 - 1e-12)
    bins = []
    for lower in np.arange(0, 1, 0.1):
        lower = round(float(lower), 1)
        upper = round(float(lower + 0.1), 10)
        inside = (p >= lower) & ((p < upper) if upper < 1 else (p <= 1))
        if inside.any():
            bins.append({"lower": round(float(lower), 1), "upper": upper, "rows": int(inside.sum()),
                         "mean_probability": float(p[inside].mean()), "observed_frequency": float(y[inside].mean())})
    return {"rows": len(y), "missing_rows": int((~valid).sum()), "exceedances": int(y.sum()),
            "brier": float(np.mean((p - y) ** 2)),
            "log_loss": float(-np.mean(y * np.log(bounded) + (1-y) * np.log1p(-bounded))),
            "reliability": bins}
