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


def events_heatmap(data: pd.DataFrame, row_px: int) -> alt.Chart:
    """Cities x time, darker cell = more events in the window."""

    cells = with_step(
        data.groupby(["city", "window_start", "window_end"], as_index=False)["event_count"].sum()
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
        y=alt.Y("city:N", title=None, sort="ascending",
                axis=alt.Axis(labelOverlap=False, labelFontSize=11)),
        color=alt.Color(
            "event_count:Q", title="Événements",
            scale=alt.Scale(range=HEAT_RANGE),
            legend=alt.Legend(orient="right", gradientLength=row_px * cells["city"].nunique()),
        ),
        tooltip=tooltip(**{"Heure": "time_text", "Ville": "city", "Événements": "events_text"}),
    )


def amount_by_city(latest: pd.DataFrame, height: int) -> alt.Chart:
    """Vertical bars, one per city, largest first."""

    by_city = latest.groupby("city", as_index=False)["total_mad"].sum()
    by_city["short"] = by_city["city"].map(short_names())
    by_city["amount_text"] = by_city["total_mad"].map(mad)
    return alt.Chart(by_city, height=height).mark_bar(
        color=PALETTE["amount"], cornerRadiusTopLeft=3, cornerRadiusTopRight=3,
    ).encode(
        x=alt.X("short:N", sort="-y", title=None,
                axis=alt.Axis(labelAngle=0, labelOverlap=False)),
        y=alt.Y("total_mad:Q", title="MAD", axis=alt.Axis(format="~s")),
        tooltip=tooltip(Ville="city", Montant="amount_text"),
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


def by_category(data: pd.DataFrame) -> pd.DataFrame:
    """Totals per category over all windows and selected cities."""

    totals = data.groupby("merchant_category", as_index=False)[
        ["event_count", "total_mad", "rejected_count"]
    ].sum()
    totals["label"] = totals["merchant_category"].map(CATEGORY_LABELS).fillna(
        totals["merchant_category"])
    totals["rate"] = totals["rejected_count"] * 100 / totals["event_count"]
    totals["amount_text"] = totals["total_mad"].map(mad)
    totals["rate_text"] = totals["rate"].map(percent)
    totals["events_text"] = totals["event_count"].map(integer)
    return totals


def category_city_heatmap(data: pd.DataFrame, row_px: int) -> alt.Chart:
    """Categories x cities, darker cell = larger amount collected."""

    cells = data.groupby(["merchant_category", "city"], as_index=False)[
        ["event_count", "total_mad"]
    ].sum()
    cells = cells.assign(
        label=cells["merchant_category"].map(CATEGORY_LABELS).fillna(cells["merchant_category"]),
        amount_text=cells["total_mad"].map(mad),
        events_text=cells["event_count"].map(integer),
    )
    return alt.Chart(cells, height=alt.Step(row_px)).mark_rect(
        stroke="#ffffff", strokeWidth=1,
    ).encode(
        x=alt.X("city:N", title=None, sort="ascending",
                axis=alt.Axis(labelAngle=0, labelOverlap=False, orient="top")),
        y=alt.Y("label:N", title=None, sort="ascending",
                axis=alt.Axis(labelOverlap=False, labelFontSize=11)),
        color=alt.Color(
            "total_mad:Q", title="MAD", scale=alt.Scale(range=HEAT_RANGE),
            legend=alt.Legend(orient="right", format="~s",
                              gradientLength=row_px * cells["label"].nunique()),
        ),
        tooltip=tooltip(**{"Catégorie": "label", "Ville": "city", "Montant": "amount_text",
                           "Paiements": "events_text"}),
    )


def amount_by_category(data: pd.DataFrame, height: int) -> alt.Chart:
    """Vertical bars, one per category, largest first."""

    return alt.Chart(by_category(data), height=height).mark_bar(
        color=PALETTE["amount"], cornerRadiusTopLeft=3, cornerRadiusTopRight=3,
    ).encode(
        x=alt.X("label:N", sort="-y", title=None, axis=alt.Axis(labelAngle=0, labelOverlap=False)),
        y=alt.Y("total_mad:Q", title="MAD", axis=alt.Axis(format="~s")),
        tooltip=tooltip(**{"Catégorie": "label", "Montant": "amount_text"}),
    )


def rejection_by_category(data: pd.DataFrame, height: int) -> alt.Chart:
    """Vertical bars: rejected / payments per category."""

    return alt.Chart(by_category(data), height=height).mark_bar(
        color=PALETTE["danger"], cornerRadiusTopLeft=3, cornerRadiusTopRight=3,
    ).encode(
        x=alt.X("label:N", sort="-y", title=None, axis=alt.Axis(labelAngle=0, labelOverlap=False)),
        y=alt.Y("rate:Q", title="%"),
        tooltip=tooltip(**{"Catégorie": "label", "Taux de rejet": "rate_text"}),
    )
