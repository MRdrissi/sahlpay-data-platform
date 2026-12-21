import pandas as pd

import charts


def windows(minutes_between: int, count: int = 3, cities=("Rabat", "Fes")) -> pd.DataFrame:
    start = pd.Timestamp("2026-12-19 10:00", tz="UTC")
    rows = []
    for i in range(count):
        window_start = start + pd.Timedelta(minutes=minutes_between * i)
        for city in cities:
            rows.append({
                "city": city, "window_start": window_start,
                "window_end": window_start + pd.Timedelta(minutes=10),
                "event_count": 10 + i, "rejected_count": i, "total_mad": 100.0 * (i + 1),
            })
    return pd.DataFrame(rows)


def test_tumbling_windows_span_their_ten_minutes():
    data = charts.with_step(windows(10))
    assert (data["window_next"] - data["window_start"] == pd.Timedelta(minutes=10)).all()


def test_sliding_windows_do_not_overlap_on_screen():
    data = charts.with_step(windows(5))
    assert (data["window_next"] - data["window_start"] == pd.Timedelta(minutes=5)).all()


def test_single_window_uses_its_duration():
    data = charts.with_step(windows(10, count=1))
    assert (data["window_next"] == data["window_end"]).all()


def test_heatmap_has_one_cell_per_city_and_window():
    spec = charts.events_heatmap(windows(10), row_px=19).to_dict()
    assert spec["mark"]["type"] == "rect"
    assert spec["encoding"]["y"]["field"] == "city"
    assert len(spec["datasets"][spec["data"]["name"]]) == 6


def test_rejection_rate_is_computed_over_all_cities():
    spec = charts.rejection_rate(windows(10), height=150).to_dict()
    rates = [row["rate"] for row in spec["datasets"][spec["data"]["name"]]]
    assert rates == [0.0, 2 * 100 / 22, 4 * 100 / 24]


def test_amount_bars_are_vertical_and_sorted():
    spec = charts.amount_by_city(windows(10), height=150).to_dict()
    assert spec["encoding"]["x"]["field"] == "short"
    assert spec["encoding"]["x"]["sort"] == "-y"


def test_bars_span_from_just_under_the_minimum_to_the_maximum():
    spec = charts.rejection_rate(windows(10), height=150).to_dict()
    low, high = spec["encoding"]["y"]["scale"]["domain"]
    assert spec["encoding"]["y2"] == {"datum": low}
    assert 0 <= low < 2 * 100 / 22 < 4 * 100 / 24 < high
    spec = charts.amount_by_city(windows(10, count=1), height=150).to_dict()
    assert spec["encoding"]["y"]["scale"]["domain"] == [95.0, 105.0]  # equal amounts


def test_leading_nearly_empty_windows_are_dropped():
    data = windows(10, count=5)
    data.loc[data["window_start"] == data["window_start"].min(), "event_count"] = 1
    kept = charts.active_windows(data)
    assert kept["window_start"].nunique() == 4
    assert charts.active_windows(windows(10))["window_start"].nunique() == 3


def test_short_names_tell_every_city_apart():
    names = charts.short_names()
    assert names["Rabat"] == "R" and names["Casablanca"] == "C"
    assert names["Marrakech"] == "Ma" and names["Meknes"] == "Me"
    assert names["Tanger"] == "Ta" and names["Tetouan"] == "Te"
    assert len(set(names.values())) == len(names)


def tooltip_of(chart) -> dict[str, str]:
    return {t["title"]: t["field"] for t in chart.to_dict()["encoding"]["tooltip"]}


def test_hover_shows_only_the_needed_fields_in_french():
    data = windows(10)
    assert tooltip_of(charts.events_heatmap(data, row_px=19)) == {
        "Heure": "time_text", "Ville": "city", "Événements": "events_text"}
    assert tooltip_of(charts.amount_by_city(data, height=150)) == {
        "Ville": "city", "Montant": "amount_text"}
    assert tooltip_of(charts.rejection_rate(data, height=150)) == {
        "Heure": "time_text", "Taux de rejet": "rate_text"}


def test_hover_values_use_french_formats():
    spec = charts.amount_by_city(windows(10, count=1), height=150).to_dict()
    row = spec["datasets"][spec["data"]["name"]][0]
    assert row["city"] == "Fes" and row["amount_text"] == "100,00 MAD"
    spec = charts.rejection_rate(windows(10), height=150).to_dict()
    row = spec["datasets"][spec["data"]["name"]][1]
    assert row["time_text"] == "19/12 10:10 UTC" and row["rate_text"] == "9,09 %"


def test_heatmap_rows_have_a_fixed_step():
    spec = charts.events_heatmap(windows(10), row_px=19).to_dict()
    assert spec["height"] == {"step": 19}


def test_compact_amounts():
    from ui import compact_mad
    assert compact_mad(2_800_000) == "2,8M MAD"
    assert compact_mad(158_660) == "158,66K MAD"
    assert compact_mad(284_100_984.68) == "284,1M MAD"
    assert compact_mad(980.5) == "980,5 MAD"
