"""Altair charts of the Indicateurs page.

Each window is drawn from its start to the next window start (the step):
tumbling windows (10 min) touch each other, sliding windows (10 min every
5 min) do not overlap on screen.
"""

import altair as alt
import pandas as pd

from contracts import CITIES
from ui import PALETTE, integer, mad, percent

# Window start, UTC: the title is left out to give the cells more height.
TIME_AXIS = alt.Axis(format="%H:%M", title=None, labelOverlap=True)
# Light to dark blue, from the primary colour of the theme.
HEAT_RANGE = ["#eff6ff", "#93c5fd", PALETTE["primary"], "#1e3a8a"]


def short_names(cities=CITIES) -> dict[str, str]:
    """Shortest prefix telling each city apart: "R" for Rabat, but "Ma" and
    "Me" for Marrakech and Meknes."""

    names = {}
    for city in cities:
        size = 1
        while any(o != city and o[:size].lower() == city[:size].lower() for o in cities):
            size += 1
        names[city] = city[:size]
    return names


def time_label(starts: pd.Series) -> pd.Series:
    return starts.dt.strftime("%d/%m %H:%M UTC")


def tooltip(**fields: str) -> list[alt.Tooltip]:
    """Hover text: French titles, values already formatted as text (Vega's
    own number format would use English separators)."""

    return [alt.Tooltip(f"{field}:N", title=title) for title, field in fields.items()]


def with_step(data: pd.DataFrame) -> pd.DataFrame:
    """Adds window_next = window_start + step between two windows."""

    starts = pd.Series(sorted(data["window_start"].unique()))
    steps = starts.diff().dropna()
    step = steps.min() if not steps.empty else data["window_end"].iloc[0] - data["window_start"].iloc[0]
    return data.assign(window_next=data["window_start"] + step)


def events_heatmap(data: pd.DataFrame, row_px: int, by: str = "city",
                   by_title: str = "Ville") -> alt.Chart:
    """Rows (cities or categories) x time, darker cell = more events."""

    cells = with_step(
        data.groupby([by, "window_start", "window_end"], as_index=False)["event_count"].sum()
    )
    cells = cells.assign(time_text=time_label(cells["window_start"]),
                         events_text=cells["event_count"].map(integer))
    # One fixed step per city row (integer pixels: equal gaps), and a white
    # border around each cell to separate rows and windows.
    return alt.Chart(cells, height=alt.Step(row_px)).mark_rect(
        stroke="#ffffff", strokeWidth=1,
    ).encode(
        x=alt.X("window_start:T", axis=TIME_AXIS),
        x2="window_next:T",
        y=alt.Y(f"{by}:N", title=None, sort="ascending",
                axis=alt.Axis(labelOverlap=False, labelFontSize=11)),
        color=alt.Color(
            "event_count:Q", title="Événements",
            scale=alt.Scale(range=HEAT_RANGE),
            legend=alt.Legend(orient="right", gradientLength=row_px * cells[by].nunique()),
        ),
        tooltip=tooltip(**{"Heure": "time_text", by_title: by, "Événements": "events_text"}),
    )


def amount_by_city(data: pd.DataFrame, height: int, by: str = "city",
                   by_title: str = "Ville") -> alt.Chart:
    """Vertical bars, one per city (shortest distinct prefix on the axis)
    or per category (full name), largest first."""

    by_city = data.groupby(by, as_index=False)["total_mad"].sum()
    by_city["short"] = by_city[by].map(short_names()) if by == "city" else by_city[by]
    by_city["amount_text"] = by_city["total_mad"].map(mad)
    return alt.Chart(by_city, height=height).mark_bar(
        color=PALETTE["amount"], cornerRadiusTopLeft=3, cornerRadiusTopRight=3,
    ).encode(
        x=alt.X("short:N", sort="-y", title=None,
                axis=alt.Axis(labelAngle=0, labelOverlap=False)),
        y=alt.Y("total_mad:Q", title="MAD", axis=alt.Axis(format="~s")),
        tooltip=tooltip(**{by_title: by, "Montant": "amount_text"}),
    )


def rejection_rate(data: pd.DataFrame, height: int) -> alt.Chart:
    """Vertical bars, one per window: rejected / events, all selected cities."""

    overall = data.groupby(["window_start", "window_end"], as_index=False)[
        ["rejected_count", "event_count"]
    ].sum()
    overall["rate"] = overall["rejected_count"] * 100 / overall["event_count"]
    overall["time_text"] = time_label(overall["window_start"])
    overall["rate_text"] = overall["rate"].map(percent)
    return alt.Chart(with_step(overall), height=height).mark_bar(
        color=PALETTE["danger"], stroke="#ffffff", strokeWidth=1,
    ).encode(
        x=alt.X("window_start:T", axis=TIME_AXIS),
        x2="window_next:T",
        # x and x2 are both set, so the bar base must be given explicitly.
        y=alt.Y("rate:Q", title="%"),
        y2=alt.datum(0),
        tooltip=tooltip(**{"Heure": "time_text", "Taux de rejet": "rate_text"}),
    )


# Display names of the merchant categories (producer/config.py).
CATEGORY_LABELS = {
    "epicerie": "Épicerie", "carburant": "Carburant", "telecom": "Télécom",
    "restauration": "Restauration", "pharmacie": "Pharmacie", "e-commerce": "E-commerce",
}
