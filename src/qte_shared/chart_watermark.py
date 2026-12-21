"""The mark every chart this engine sends is drawn over.

One place for its text and its look, so that a position chart and a forecast chart
carry the same one. Whoever draws a new chart calls :func:`draw_watermark` once.
"""

from __future__ import annotations

from typing import Any

WATERMARK_TEXT = "@Rockingrow"
#: Points: a little smaller than the title of a chart.
WATERMARK_FONT_SIZE = 11
WATERMARK_COLOR = "#000000"
WATERMARK_ALPHA = 0.3
#: Below everything else on the axes, the grid included, so it never hides a bar.
WATERMARK_ZORDER = 0


def draw_watermark(axes: Any) -> None:
    """Draw the mark in the middle of matplotlib *axes*, beneath all they show."""
    axes.text(
        0.5,
        0.5,
        WATERMARK_TEXT,
        transform=axes.transAxes,
        ha="center",
        va="center",
        fontsize=WATERMARK_FONT_SIZE,
        color=WATERMARK_COLOR,
        alpha=WATERMARK_ALPHA,
        zorder=WATERMARK_ZORDER,
    )


__all__ = ["WATERMARK_TEXT", "WATERMARK_ZORDER", "draw_watermark"]
