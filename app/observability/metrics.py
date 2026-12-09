from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

DEFAULT_LATENCY_BUCKETS: tuple[float, ...] = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
)


def _format_labels(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{v.replace(chr(34), chr(92) + chr(34))}"' for k, v in labels)
    return "{" + inner + "}"


@dataclass
class _HistogramData:
    buckets: tuple[float, ...]
    counts: list[int] = field(init=False)
    total_count: int = 0
    total_sum: float = 0.0

    def __post_init__(self) -> None:
        self.counts = [0 for _ in self.buckets]

    def observe(self, value: float) -> None:
        self.total_count += 1
        self.total_sum += value
        for i, upper in enumerate(self.buckets):
            if value <= upper:
                self.counts[i] += 1


class MetricsRegistry:
    """Lightweight in-process Prometheus exposition metrics collector (zero external dependencies)."""

    def __init__(self) -> None:
        self._counters: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(lambda: defaultdict(float))
        self._gauges: dict[str, dict[tuple[tuple[str, str], ...], float]] = defaultdict(lambda: defaultdict(float))
        self._histograms: dict[str, dict[tuple[tuple[str, str], ...], _HistogramData]] = defaultdict(dict)
        self._help: dict[str, tuple[str, str]] = {
            "tree_engine_runs_submitted_total": ("counter", "Total runs submitted to the Gateway"),
            "tree_engine_runs_forked_total": ("counter", "Total runs forked via Checkpoint Time-Travel"),
            "tree_engine_runs_terminal_total": ("counter", "Total runs reaching a terminal status"),
            "tree_engine_retries_total": ("counter", "Total retry attempts scheduled"),
            "tree_engine_dlq_replays_total": ("counter", "Total DLQ runs replayed"),
            "tree_engine_fencing_rejections_total": ("counter", "Total stale-epoch writes rejected by Fencing Token"),
            "tree_engine_rate_limited_total": ("counter", "Total requests rejected by tenant rate limiter"),
            "tree_engine_active_sse_streams": ("gauge", "Currently open SSE client streams"),
            "tree_engine_active_worker_runs": ("gauge", "Currently executing runs on workers"),
            "tree_engine_http_request_duration_seconds": ("histogram", "Gateway HTTP request latency in seconds"),
            "tree_engine_run_duration_seconds": ("histogram", "End-to-end worker execution duration in seconds"),
        }

    def inc(self, name: str, value: float = 1.0, **labels: str) -> None:
        key = tuple(sorted((k, str(v)) for k, v in labels.items()))
        self._counters[name][key] += value

    def set_gauge(self, name: str, value: float, **labels: str) -> None:
        key = tuple(sorted((k, str(v)) for k, v in labels.items()))
        self._gauges[name][key] = value

    def inc_gauge(self, name: str, delta: float = 1.0, **labels: str) -> None:
        key = tuple(sorted((k, str(v)) for k, v in labels.items()))
        self._gauges[name][key] += delta

    def observe(
        self,
        name: str,
        value: float,
        *,
        buckets: tuple[float, ...] = DEFAULT_LATENCY_BUCKETS,
        **labels: str,
    ) -> None:
        key = tuple(sorted((k, str(v)) for k, v in labels.items()))
        hist = self._histograms[name].get(key)
        if hist is None:
            hist = _HistogramData(buckets=buckets)
            self._histograms[name][key] = hist
        hist.observe(value)

    def counter_value(self, name: str, **labels: str) -> float:
        key = tuple(sorted((k, str(v)) for k, v in labels.items()))
        return self._counters[name].get(key, 0.0)

    def gauge_value(self, name: str, **labels: str) -> float:
        key = tuple(sorted((k, str(v)) for k, v in labels.items()))
        return self._gauges[name].get(key, 0.0)

    def render_prometheus(self, extra_gauges: dict[str, dict[tuple[tuple[str, str], ...], float]] | None = None) -> str:
        """Render all metrics in Prometheus text exposition format (version 0.0.4)."""
        lines: list[str] = []

        for name, (mtype, help_text) in self._help.items():
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} {mtype}")

            if mtype == "counter":
                series = self._counters.get(name, {})
                if not series:
                    lines.append(f"{name} 0")
                else:
                    for labels, val in sorted(series.items()):
                        lines.append(f"{name}{_format_labels(labels)} {val:g}")

            elif mtype == "gauge":
                series = self._gauges.get(name, {})
                if not series:
                    lines.append(f"{name} 0")
                else:
                    for labels, val in sorted(series.items()):
                        lines.append(f"{name}{_format_labels(labels)} {val:g}")

            elif mtype == "histogram":
                series = self._histograms.get(name, {})
                for labels, hist in sorted(series.items()):
                    for upper, count in zip(hist.buckets, hist.counts, strict=True):
                        b_labels = tuple(sorted((*labels, ("le", str(upper)))))
                        lines.append(f"{name}_bucket{_format_labels(b_labels)} {count}")
                    inf_labels = tuple(sorted((*labels, ("le", "+Inf"))))
                    lines.append(f"{name}_bucket{_format_labels(inf_labels)} {hist.total_count}")
                    lines.append(f"{name}_sum{_format_labels(labels)} {hist.total_sum:.6f}")
                    lines.append(f"{name}_count{_format_labels(labels)} {hist.total_count}")

        if extra_gauges:
            for name, series in extra_gauges.items():
                lines.append(f"# TYPE {name} gauge")
                for labels, val in sorted(series.items()):
                    lines.append(f"{name}{_format_labels(labels)} {val:g}")

        lines.append("")
        return "\n".join(lines)
