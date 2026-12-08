"""Estilo de gráficos (paleta de referencia validada; ver docs/ARQUITECTURA.md).

- Magnitud -> rampa secuencial azul (claro -> oscuro).
- Polaridad (mejor/peor que la base) -> divergente azul <-> rojo con gris neutro.
- Un solo eje Y por gráfico; tooltips en todas las marcas.
"""
from __future__ import annotations

import plotly.graph_objects as go

SURFACE = "#ffffff"
TEXT = "#191919"
TEXT2 = "#666666"
GRID = "#e7e7e7"
AXIS = "#c2c2c2"
BLUE = "#257de0"
RED = "#ec4647"
NEUTRAL = "#efefef"
MISSING = "#c2c2c2"
SEQ = ["#84b9f3", "#6aabf1", "#519ced", "#338ced", "#257de0", "#2370cd", "#1b64be", "#1757ac", "#0f4a96", "#0e3d7e"]
SEQ_SCALE = [[i / (len(SEQ) - 1), c] for i, c in enumerate(SEQ)]
DIV_SCALE = [[0.0, RED], [0.5, NEUTRAL], [1.0, BLUE]]


def style(fig: go.Figure, title: str | None = None, height: int = 380, yfmt: str | None = None,
          xfmt: str | None = None) -> go.Figure:
    fig.update_layout(
        title={"text": title, "font": {"size": 15, "color": TEXT}} if title else None,
        paper_bgcolor=SURFACE, plot_bgcolor=SURFACE, height=height,
        font={"color": TEXT2, "size": 12}, margin={"l": 10, "r": 10, "t": 50 if title else 20, "b": 10},
        hoverlabel={"bgcolor": SURFACE, "font": {"color": TEXT}}, bargap=0.25,
        legend={"orientation": "h", "y": 1.08, "x": 0},
    )
    fig.update_xaxes(gridcolor=GRID, linecolor=AXIS, zeroline=False, tickformat=xfmt)
    fig.update_yaxes(gridcolor=GRID, linecolor=AXIS, zeroline=False, tickformat=yfmt)
    fig.update_traces(selector={"type": "bar"}, marker_line_width=0)
    return fig


def bar_single(x, y, title, horizontal=False, fmt=None, hover=None, height=380):
    fig = go.Figure(go.Bar(
        x=y if horizontal else x, y=x if horizontal else y, orientation="h" if horizontal else "v",
        marker_color=BLUE, hovertemplate=hover or ("%{y}: %{x}<extra></extra>" if horizontal else "%{x}: %{y}<extra></extra>")))
    return style(fig, title, height, xfmt=fmt if horizontal else None, yfmt=None if horizontal else fmt)


def histogram(values, title, xlabel, nbins=25, fmt=None):
    fig = go.Figure(go.Histogram(x=values, nbinsx=nbins, marker_color=BLUE,
                                 hovertemplate=f"{xlabel}: %{{x}}<br>Nº: %{{y}}<extra></extra>"))
    fig.update_xaxes(title_text=xlabel)
    fig.update_yaxes(title_text="Número de inmuebles")
    return style(fig, title, xfmt=fmt)


def diverging_bars(labels, deltas, title, fmt=".1%"):
    """Desviación respecto al escenario base: azul mejor, rojo peor, gris ~0."""
    colors = [BLUE if d > 0.0005 else (RED if d < -0.0005 else MISSING) for d in deltas]
    fig = go.Figure(go.Bar(x=deltas, y=labels, orientation="h", marker_color=colors,
                           hovertemplate="%{y}: %{x:" + fmt + "}<extra></extra>"))
    fig.update_yaxes(autorange="reversed")
    return style(fig, title, height=max(300, 28 * len(labels) + 80), xfmt=fmt)
