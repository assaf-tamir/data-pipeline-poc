"""Streamlit dashboard for Israel Public Transit: Planned (GTFS) vs. Actual (SIRI)."""

from __future__ import annotations

from datetime import date
from typing import Any

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

from dashboard.data import (
    STOP_COVERAGE_MIN_RATIO,
    fetch_available_dates,
    fetch_daily_kpis,
    fetch_daily_trends,
    fetch_hourly_breakdown,
    fetch_live_buses,
    fetch_live_line_speeds,
    fetch_operator_ranking,
    fetch_stop_delays,
    fetch_worst_lines,
    line_location_url,
    prepare_stop_map_rows,
    summarize_weekday_vs_weekend,
)

ALL_OPERATORS = "כל המפעילים"
ALL_LINES = "כל הקווים"
TAB_LABELS = {
    "operators": "📊 מפעילים וקווים בעייתיים",
    "stops": "🚏 איחורים ברמת התחנה",
    "trends": "📈 מגמות רב-יומיות",
    "hourly": "⏰ פילוח שעתי",
    "live": "🗺️ מפה חיה ו-Spark Streaming",
}
WEEKDAYS = ("שני", "שלישי", "רביעי", "חמישי", "שישי", "שבת", "ראשון")
TABLE_LABELS = {
    "period_type": "סוג יום",
    "days": "ימים",
    "avg_daily_planned": "ממוצע נסיעות ליום",
    "date_str": "תאריך",
    "day_name": "יום",
    "day_type": "סוג יום",
    "hour": "שעה",
    "analyzed_lines": "קווים",
    "planned_rides": "מתוכננות",
    "executed_rides": "בוצעו",
    "missed_rides": "חסרות",
    "missed_pct": "נסיעות חסרות (%)",
    "avg_duration_delta_min": "חריגת משך (דק׳)",
    "stop_coverage_pct": "כיסוי תחנות (%)",
    "avg_stop_delay_min": "איחור תחנות (דק׳)",
    "stop_on_time_pct": "תחנות בזמן (%)",
    "stop_code": "מק״ט תחנה",
    "stop_name": "שם תחנה",
    "city": "עיר",
    "valid_delay_stops": "תצפיות",
    "avg_delay_min": "איחור ממוצע (דק׳)",
    "p90_delay_min": "איחור באחוזון 90 (דק׳)",
    "on_time_pct": "בזמן (%)",
    "late_5m_pct": "איחור מעל 5 דק׳ (%)",
    "route_name": "מסלול",
    "timestamp": "תחילת חלון",
    "window_end": "סוף חלון",
    "line_ref": "מזהה קו",
    "line_number": "מספר קו",
    "operator_name": "מפעיל",
    "pings": "דיווחים",
    "avg_speed_kmh": "מהירות ממוצעת (קמ״ש)",
    "stopped_pct": "דיווחים בעצירה (%)",
    "location": "מיקום ממוצע",
}
TABLE_FORMATS = {
    "hour": "%02d:00",
    "missed_pct": "%.2f%%",
    "avg_duration_delta_min": "%.1f",
    "avg_stop_delay_min": "%.1f",
    "stop_coverage_pct": "%.1f%%",
    "stop_on_time_pct": "%.1f%%",
    "avg_delay_min": "%.1f",
    "p90_delay_min": "%.1f",
    "on_time_pct": "%.1f%%",
    "late_5m_pct": "%.1f%%",
    "avg_speed_kmh": "%.1f",
    "stopped_pct": "%.1f%%",
}

RTL_CSS = """
<style>
[data-testid="stAppViewContainer"],
[data-testid="stSidebar"],
[data-testid="stHeading"],
[data-testid="stMarkdown"] [data-testid="stMarkdownContainer"] {
    direction: rtl;
    text-align: right;
}
[data-testid="stVegaLiteChart"],
[data-testid="stDeckGlJsonChart"],
[data-testid="stDataFrame"] {
    direction: ltr;
}
[data-testid="stMetricDelta"] > div {
    justify-content: flex-start;
}
[class*="st-key-report_"] table {
    direction: ltr;
}
[class*="st-key-report_"] :is(th, td) {
    text-align: center !important;
    vertical-align: middle;
    padding: 0.5rem 0.3rem;
}
.st-key-report_line_speeds td:nth-child(-n+2) p,
.st-key-report_daily td:first-child p {
    white-space: nowrap;
}
[class*="st-key-report_"] th {
    direction: rtl;
    font-weight: 600;
}
[class*="st-key-report_"] td p {
    unicode-bidi: plaintext;
}
.st-key-report_lines td:nth-child(3) {
    max-width: 28rem;
    white-space: normal;
    overflow-wrap: anywhere;
}
</style>
"""

st.set_page_config(
    page_title="Israel Transit Monitor | GTFS vs SIRI",
    page_icon="🚌",
    layout="wide",
)


@st.cache_data(ttl=60)
def load_daily_trends(operator: str | None) -> pd.DataFrame:
    df = pd.DataFrame(fetch_daily_trends(operator))
    if df.empty:
        return df
    df["date_str"] = df["full_date"].astype(str)
    df["day_name"] = df["full_date"].map(lambda day: WEEKDAYS[day.weekday()])
    df["day_type"] = df["is_weekend"].map({True: "סוף שבוע", False: "יום חול"})
    for col in (
        "missed_pct",
        "avg_duration_delta_min",
        "avg_stop_delay_min",
        "stop_on_time_pct",
        "stop_coverage_pct",
    ):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


@st.cache_data(ttl=60)
def load_dates() -> list[date]:
    return fetch_available_dates()


@st.cache_data(ttl=60)
def load_kpis(service_date: date, operator: str | None) -> dict[str, Any]:
    return fetch_daily_kpis(service_date, operator)


@st.cache_data(ttl=60)
def load_operators(service_date: date) -> pd.DataFrame:
    df = pd.DataFrame(fetch_operator_ranking(service_date))
    for col in ("missed_pct", "avg_duration_delta_min"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


@st.cache_data(ttl=60)
def load_worst_lines(service_date: date, operator: str | None, limit: int) -> pd.DataFrame:
    df = pd.DataFrame(fetch_worst_lines(service_date, operator, limit))
    for col in ("missed_pct", "avg_duration_delta_min", "avg_speed_kmh"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


@st.cache_data(ttl=60)
def load_hourly(service_date: date, operator: str | None) -> pd.DataFrame:
    df = pd.DataFrame(fetch_hourly_breakdown(service_date, operator))
    for col in ("missed_pct", "avg_duration_delta_min"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


@st.cache_data(ttl=15)
def load_live_buses(operator: str | None) -> pd.DataFrame:
    return pd.DataFrame(fetch_live_buses(limit=500, operator_name=operator))


@st.cache_data(ttl=15)
def load_live_speeds() -> pd.DataFrame:
    df = pd.DataFrame(fetch_live_line_speeds(limit=50))
    if "location" in df:
        df["location"] = df["location"].map(line_location_url)
    return df


@st.cache_data(ttl=60)
def load_stop_delays(service_date: date, operator: str | None) -> pd.DataFrame:
    df = pd.DataFrame(fetch_stop_delays(service_date, operator))
    numeric_cols = (
        "lat",
        "lon",
        "avg_delay_min",
        "p90_delay_min",
        "on_time_pct",
        "late_5m_pct",
    )
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def render_kpis(kpis: dict[str, Any]) -> None:
    planned = int(kpis.get("planned_rides") or 0)
    executed = int(kpis.get("executed_rides") or 0)
    missed = int(kpis.get("missed_rides") or 0)
    missed_pct = float(kpis.get("missed_pct") or 0.0)
    delta_min = kpis.get("avg_duration_delta_min")
    delta_str = f"\u200e{float(delta_min):.1f}\u200e דק'" if delta_min is not None else "N/A"

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("נסיעות מתוכננות (GTFS)", f"{planned:,}")
    c2.metric("נסיעות שבוצעו (SIRI)", f"{executed:,}")
    c3.metric("נסיעות חסרות", f"{missed:,}", delta=f"{missed_pct:.2f}%", delta_color="inverse")
    c4.metric("חריגת משך נסיעה ממוצעת", delta_str)


def render_operators_and_lines(
    ops_df: pd.DataFrame,
    worst_df: pd.DataFrame,
) -> None:
    st.subheader("דירוג מפעילים לפי אחוז נסיעות חסרות")
    if ops_df.empty:
        st.info("אין נתוני מפעילים לתאריך זה.")
    else:
        chart = (
            alt.Chart(ops_df)
            .mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4)
            .encode(
                x=alt.X("missed_pct:Q", title="אחוז נסיעות חסרות (%)"),
                y=alt.Y(
                    "operator_name:N",
                    sort="-x",
                    title="מפעיל",
                    axis=alt.Axis(labelLimit=200),
                ),
                color=alt.Color(
                    "missed_pct:Q",
                    scale=alt.Scale(scheme="reds"),
                    legend=None,
                ),
                tooltip=[
                    alt.Tooltip("operator_name:N", title="מפעיל"),
                    alt.Tooltip("planned_rides:Q", title="מתוכננות", format=","),
                    alt.Tooltip("missed_rides:Q", title="חסרות", format=","),
                    alt.Tooltip("missed_pct:Q", title="% חסרות", format=".2f"),
                    alt.Tooltip("avg_duration_delta_min:Q", title="חריגת משך (דק')", format=".1f"),
                ],
            )
            .properties(height=max(260, len(ops_df) * 34))
        )
        st.altair_chart(chart, width="stretch")
        render_report_table(ops_df, key="operators")

    st.divider()
    st.subheader("הקווים הבעייתיים ביותר (לפחות 5 נסיעות מתוכננות)")
    if worst_df.empty:
        st.info("אין קווים העומדים בסף הסינון לתאריך זה.")
    else:
        render_report_table(worst_df, key="lines")


def render_hourly(hourly_df: pd.DataFrame) -> None:
    st.subheader("פילוח שעתי — נסיעות חסרות וחריגת משך נסיעה")
    if hourly_df.empty:
        st.info("אין נתונים שעתיים לתאריך זה.")
        return

    col_left, col_right = st.columns(2)
    with col_left:
        st.markdown("**אחוז אי-ביצוע לפי שעה**")
        missed_chart = (
            alt.Chart(hourly_df)
            .mark_bar(color="#ef4444")
            .encode(
                x=alt.X("hour:O", title="שעת יציאה מתוכננת (שעון ישראל)"),
                y=alt.Y("missed_pct:Q", title="אחוז נסיעות חסרות (%)"),
                tooltip=[
                    alt.Tooltip("hour:O", title="שעה"),
                    alt.Tooltip("planned_rides:Q", title="מתוכננות"),
                    alt.Tooltip("missed_rides:Q", title="חסרות"),
                    alt.Tooltip("missed_pct:Q", title="% חסרות", format=".2f"),
                ],
            )
            .properties(height=320)
        )
        st.altair_chart(missed_chart, width="stretch")

    with col_right:
        st.markdown("**חריגת משך נסיעה ממוצעת (בפועל פחות תכנון)**")
        delta_chart = (
            alt.Chart(hourly_df.dropna(subset=["avg_duration_delta_min"]))
            .mark_line(point=True, color="#2563eb")
            .encode(
                x=alt.X("hour:O", title="שעת יציאה מתוכננת (שעון ישראל)"),
                y=alt.Y("avg_duration_delta_min:Q", title="חריגת משך ממוצעת (דקות)"),
                tooltip=[
                    alt.Tooltip("hour:O", title="שעה"),
                    alt.Tooltip("avg_duration_delta_min:Q", title="חריגה (דק')", format=".1f"),
                ],
            )
            .properties(height=320)
        )
        st.altair_chart(delta_chart, width="stretch")

    render_report_table(hourly_df, key="hourly")


@st.dialog("מיון, חיפוש והורדה", width="large")
def show_table_tools(df: pd.DataFrame) -> None:
    config = {
        TABLE_LABELS[field]: st.column_config.NumberColumn(format=fmt)
        for field, fmt in TABLE_FORMATS.items()
        if field in df
    }
    if "location" in df:
        config[TABLE_LABELS["location"]] = st.column_config.LinkColumn(
            help="קו רוחב וקו אורך ממוצעים בחמש הדקות האלה. לחצו לפתיחה במפות Google.",
            display_text=r".*query=(.*)",
            width="medium",
        )
    st.dataframe(df.rename(columns=TABLE_LABELS), hide_index=True, column_config=config)


def format_table_cell(field: str, value: Any) -> str:
    if pd.isna(value):
        return "—"
    if field == "location":
        return f"[{value.partition('query=')[2]}]({value})"
    if field == "route_name":
        return str(value).replace("<->", " ↔ ")
    if field in TABLE_FORMATS:
        return TABLE_FORMATS[field] % value
    return str(value)


def render_report_table(df: pd.DataFrame, *, key: str) -> None:
    """Center the report headers while keeping typed values for sorting and export."""
    table = {
        TABLE_LABELS.get(field, field): [format_table_cell(field, value) for value in df[field]]
        for field in df.columns
    }
    with st.container(key=f"report_{key}"):
        st.table(table, hide_index=True, height=400 if len(df) > 10 else "content")
        if st.button("מיון, חיפוש והורדה", icon=":material/table_view:", key=f"tools_{key}"):
            show_table_tools(df)


def render_live_tab(operator: str | None) -> None:
    st.subheader("מפת אוטובוסים חיה")
    buses_df = load_live_buses(operator)
    if buses_df.empty:
        st.warning("לא נמצאו נקודות GPS חיות ב-Elasticsearch. ודא ש-bus-producer ו-es-sink רצים.")
    else:
        status_counts = buses_df["traffic_status"].value_counts()
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("אוטובוסים ייחודיים במפה", f"{len(buses_df):,}")
        m2.metric("זורם", int(status_counts.get("FLOWING", 0)))
        m3.metric("עמוס", int(status_counts.get("CONGESTED", 0)))
        m4.metric("עומד", int(status_counts.get("STOPPED", 0)))

        layer = pdk.Layer(
            "ScatterplotLayer",
            data=buses_df,
            get_position="[lon, lat]",
            get_fill_color="color",
            get_radius=250,
            radius_min_pixels=5,
            radius_max_pixels=14,
            pickable=True,
        )
        view_state = pdk.ViewState(
            latitude=float(buses_df["lat"].mean()),
            longitude=float(buses_df["lon"].mean()),
            zoom=8.5,
        )
        tooltip = {
            "html": (
                "<div dir='rtl'>"
                "<b>מפעיל:</b> {operator_name}<br/>"
                "<b>קו:</b> {line_number}<br/>"
                '<b>מהירות:</b> {velocity_kmh} קמ"ש ({traffic_status})<br/>'
                "<b>מסלול:</b> {route_name}"
                "</div>"
            ),
            "style": {"backgroundColor": "#1e293b", "color": "white"},
        }
        st.pydeck_chart(pdk.Deck(layers=[layer], initial_view_state=view_state, tooltip=tooltip))

    st.divider()
    st.subheader("מדדי מהירות בחלונות של 5 דקות")
    speeds_df = load_live_speeds()
    if speeds_df.empty:
        st.info("עדיין אין חלונות 5 דקות ב-poc-transit-line-speed.")
    else:
        render_report_table(speeds_df, key="line_speeds")


def render_stop_delays(stops_df: pd.DataFrame, top_n: int) -> None:
    st.subheader("איחורי הגעה ברמת התחנה")
    if stops_df.empty:
        st.info("אין נתוני איחור תחנות לתאריך או למפעיל שנבחרו (סף מינימום: 5 תצפיות GPS לתחנה).")
        return

    line_options = [ALL_LINES, *sorted(stops_df["line_number"].dropna().astype(str).unique())]
    requested_line = st.query_params.get("line")
    selected_line = st.selectbox(
        "סינון לפי קו (אופציונלי)",
        line_options,
        index=line_options.index(requested_line) if requested_line in line_options else 0,
    )
    filtered = (
        stops_df
        if selected_line == ALL_LINES
        else stops_df[stops_df["line_number"].astype(str) == selected_line]
    )

    weights = filtered["valid_delay_stops"].fillna(0)
    total_obs = int(weights.sum())
    if total_obs > 0:
        avg_delay = float((filtered["avg_delay_min"].fillna(0) * weights).sum() / total_obs)
        avg_p90 = float((filtered["p90_delay_min"].fillna(0) * weights).sum() / total_obs)
        avg_otp = float((filtered["on_time_pct"].fillna(0) * weights).sum() / total_obs)
    else:
        avg_delay, avg_p90, avg_otp = 0.0, 0.0, 0.0

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("תחנות מנותחות (קו × תחנה)", f"{len(filtered):,}")
    m2.metric("איחור הגעה ממוצע", f"\u200e{avg_delay:.1f}\u200e דק'")
    m3.metric("איחור P90 ממוצע", f"\u200e{avg_p90:.1f}\u200e דק'")
    m4.metric("עמידה בזמנים (עד 5 דק')", f"{avg_otp:.1f}%")

    st.caption(
        "מקרא צבעים במפה: 🟢 עד 5 דק' (בזמן) · "
        "🟠 5–15 דק' (איחור בינוני) · 🔴 מעל 15 דק' (איחור חמור)"
    )

    map_rows = prepare_stop_map_rows(filtered.to_dict(orient="records"))
    if map_rows:
        map_df = pd.DataFrame(map_rows)
        layer = pdk.Layer(
            "ScatterplotLayer",
            data=map_df,
            get_position="[lon, lat]",
            get_fill_color="color",
            get_radius="radius",
            radius_min_pixels=6,
            radius_max_pixels=18,
            opacity=0.85,
            stroked=True,
            get_line_color=[255, 255, 255],
            line_width_min_pixels=1,
            pickable=True,
        )
        view_state = pdk.ViewState(
            latitude=float(map_df["lat"].mean()),
            longitude=float(map_df["lon"].mean()),
            zoom=10.0,
        )
        tooltip = {
            "html": (
                "<div dir='rtl'>"
                "<b>{stop_name}</b> ({city}) · מק״ט {stop_code}<br/>"
                "<b>מפעיל:</b> {operator_name} | <b>קו:</b> {line_number}<br/>"
                "<b>איחור ממוצע:</b> {avg_delay_min} דק' (P90: {p90_delay_min} דק')<br/>"
                "<b>עמידה בזמנים:</b> {on_time_pct}% ({valid_delay_stops} תצפיות)"
                "</div>"
            ),
            "style": {"backgroundColor": "#1e293b", "color": "white"},
        }
        st.pydeck_chart(pdk.Deck(layers=[layer], initial_view_state=view_state, tooltip=tooltip))

    st.divider()
    st.subheader(f"דירוג {min(top_n, len(filtered))} התחנות בעלות האיחור הממוצע הגבוה ביותר")
    top_df = filtered.head(top_n).copy()
    top_df["stop_label"] = (
        "קו "
        + top_df["line_number"].astype(str)
        + " · "
        + top_df["stop_name"].astype(str)
        + " ("
        + top_df["stop_code"].astype(str)
        + ")"
    )
    chart = (
        alt.Chart(top_df)
        .mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4)
        .encode(
            x=alt.X("avg_delay_min:Q", title="איחור הגעה ממוצע (דקות)"),
            y=alt.Y(
                "stop_label:N",
                sort="-x",
                title="קו ותחנה",
                axis=alt.Axis(labelLimit=280),
            ),
            color=alt.Color(
                "avg_delay_min:Q",
                scale=alt.Scale(scheme="reds"),
                legend=None,
            ),
            tooltip=[
                alt.Tooltip("operator_name:N", title="מפעיל"),
                alt.Tooltip("line_number:N", title="קו"),
                alt.Tooltip("stop_name:N", title="תחנה"),
                alt.Tooltip("city:N", title="עיר"),
                alt.Tooltip("avg_delay_min:Q", title="איחור ממוצע (דק')", format=".1f"),
                alt.Tooltip("p90_delay_min:Q", title="איחור P90 (דק')", format=".1f"),
                alt.Tooltip("on_time_pct:Q", title="% בזמן", format=".1f"),
                alt.Tooltip("valid_delay_stops:Q", title="תצפיות", format=","),
            ],
        )
        .properties(height=max(280, len(top_df) * 28))
    )
    st.altair_chart(chart, width="stretch")

    table_cols = [
        "operator_name",
        "line_number",
        "stop_code",
        "stop_name",
        "city",
        "valid_delay_stops",
        "avg_delay_min",
        "p90_delay_min",
        "on_time_pct",
        "late_5m_pct",
    ]
    render_report_table(filtered[table_cols], key="stops")


def render_weekly_trends(trends_df: pd.DataFrame) -> None:
    st.subheader("מגמות רב-יומיות והשוואת ימי חול מול סוף שבוע")
    if trends_df.empty:
        st.info("אין נתונים היסטוריים להצגה.")
        return

    if len(trends_df) < 2:
        st.info("נטען כרגע יום שירות אחד בלבד. עם סיום ה-Backfill ב-Airflow יופיעו כאן קווי מגמה.")

    total_planned = int(trends_df["planned_rides"].sum())
    total_missed = int(trends_df["missed_rides"].sum())
    overall_missed_pct = (100.0 * total_missed / total_planned) if total_planned else 0.0
    valid_stop_days = trends_df.dropna(subset=["avg_stop_delay_min"])
    stop_weights = valid_stop_days["valid_delay_stops"].astype(float)
    avg_stop_delay = (
        float((valid_stop_days["avg_stop_delay_min"] * stop_weights).sum() / stop_weights.sum())
        if stop_weights.sum() > 0
        else None
    )
    stop_delay_str = (
        f"\u200e{avg_stop_delay:.1f}\u200e דק'" if avg_stop_delay is not None else "N/A"
    )

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("ימי שירות ב-DWH", f"{len(trends_df)}")
    m2.metric("סה״כ נסיעות מתוכננות", f"{total_planned:,}")
    m3.metric("אחוז נסיעות חסרות (מצטבר)", f"{overall_missed_pct:.2f}%")
    m4.metric("ממוצע איחור תחנות", stop_delay_str)

    incomplete = trends_df.loc[
        trends_df["valid_delay_stops"].fillna(0).gt(0) & ~trends_df["stop_data_complete"],
        "date_str",
    ].tolist()
    if incomplete:
        st.caption(
            f"כיסוי התחנות של {', '.join(incomplete)} נמוך מ־{STOP_COVERAGE_MIN_RATIO:.0%} "
            "מהיום הטיפוסי (הנתונים עדיין בעיבוד ב־OpenBus), ולכן הוא אינו נכלל בממוצעי "
            "האיחור. הריצו את היום מחדש בעוד יומיים.",
            text_alignment="center",
        )
    if int(trends_df["lines_all_days"].max()) > int(trends_df["analyzed_lines"].max()):
        st.caption(
            "בכל יום נותחה קבוצת קווים אחרת (הקווים העמוסים של אותו יום), ולכן ההשוואה בין "
            "ימים היא בקירוב. לקבוצת קווים קבועה הגדירו BATCH_LINE_REFS.",
            text_alignment="center",
        )

    col_left, col_right = st.columns(2)
    with col_left:
        st.markdown("**מגמת אחוז נסיעות חסרות לאורך זמן**")
        missed_chart = (
            alt.Chart(trends_df)
            .mark_line(point=alt.OverlayMarkDef(size=70), color="#ef4444")
            .encode(
                x=alt.X("date_str:O", title="תאריך שירות"),
                y=alt.Y("missed_pct:Q", title="אחוז נסיעות חסרות (%)"),
                tooltip=[
                    alt.Tooltip("date_str:N", title="תאריך"),
                    alt.Tooltip("day_name:N", title="יום"),
                    alt.Tooltip("planned_rides:Q", title="מתוכננות", format=","),
                    alt.Tooltip("missed_rides:Q", title="חסרות", format=","),
                    alt.Tooltip("missed_pct:Q", title="% חסרות", format=".2f"),
                ],
            )
            .properties(height=300)
        )
        st.altair_chart(missed_chart, width="stretch")

    with col_right:
        st.markdown("**מגמת איחור הגעה ממוצע ברמת התחנה**")
        delay_df = trends_df.dropna(subset=["avg_stop_delay_min"])
        if delay_df.empty:
            st.info("אין עדיין נתוני איחור תחנות לגרף המגמה.")
        else:
            delay_chart = (
                alt.Chart(delay_df)
                .mark_line(point=alt.OverlayMarkDef(size=70), color="#f59e0b")
                .encode(
                    x=alt.X("date_str:O", title="תאריך שירות"),
                    y=alt.Y("avg_stop_delay_min:Q", title="איחור הגעה ממוצע לתחנה (דק')"),
                    tooltip=[
                        alt.Tooltip("date_str:N", title="תאריך"),
                        alt.Tooltip("day_name:N", title="יום"),
                        alt.Tooltip(
                            "avg_stop_delay_min:Q", title="איחור תחנות (דק')", format=".1f"
                        ),
                        alt.Tooltip("stop_on_time_pct:Q", title="% בזמן", format=".1f"),
                        alt.Tooltip("valid_delay_stops:Q", title="תצפיות תחנה", format=","),
                    ],
                )
                .properties(height=300)
            )
            st.altair_chart(delay_chart, width="stretch")

    st.markdown("**היקף נסיעות מתוכננות לפי יום (ימי חול מול סוף שבוע)**")
    volume_chart = (
        alt.Chart(trends_df)
        .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
        .encode(
            x=alt.X("date_str:O", title="תאריך שירות"),
            y=alt.Y("planned_rides:Q", title="נסיעות מתוכננות"),
            color=alt.Color(
                "day_type:N",
                title="סוג יום",
                scale=alt.Scale(domain=["יום חול", "סוף שבוע"], range=["#2563eb", "#94a3b8"]),
            ),
            tooltip=[
                alt.Tooltip("date_str:N", title="תאריך"),
                alt.Tooltip("day_name:N", title="יום"),
                alt.Tooltip("day_type:N", title="סוג יום"),
                alt.Tooltip("planned_rides:Q", title="מתוכננות", format=","),
                alt.Tooltip("executed_rides:Q", title="בוצעו", format=","),
            ],
        )
        .properties(height=250)
    )
    st.altair_chart(volume_chart, width="stretch")

    summary_rows = summarize_weekday_vs_weekend(trends_df.to_dict(orient="records"))
    if summary_rows:
        st.subheader("השוואת ימי חול מול סוף שבוע")
        render_report_table(pd.DataFrame(summary_rows), key="comparison")

    st.subheader("טבלת סיכום יומית")
    table_cols = [
        "date_str",
        "day_name",
        "day_type",
        "analyzed_lines",
        "planned_rides",
        "executed_rides",
        "missed_rides",
        "missed_pct",
        "avg_duration_delta_min",
        "stop_coverage_pct",
        "avg_stop_delay_min",
        "stop_on_time_pct",
    ]
    render_report_table(trends_df[table_cols], key="daily")


def render_view(view: str, day: date, operator: str | None, top_n: int) -> None:
    """Use the same reports in the full dashboard and in single-view embeds."""
    if view == "operators":
        render_operators_and_lines(load_operators(day), load_worst_lines(day, operator, top_n))
    elif view == "stops":
        render_stop_delays(load_stop_delays(day, operator), top_n)
    elif view == "trends":
        render_weekly_trends(load_daily_trends(operator))
    elif view == "hourly":
        render_hourly(load_hourly(day, operator))
    elif view == "live":
        render_live_tab(operator)


def main() -> None:
    st.markdown(RTL_CSS, unsafe_allow_html=True)
    view = st.query_params.get("view")
    requested_date = st.query_params.get("date")
    if st.query_params.get("focus") == "1" and view in TAB_LABELS:
        # Hide the Streamlit toolbar: with no top padding it covers the view's heading.
        st.markdown(
            "<style>"
            '[data-testid="stHeader"] {display: none}'
            '[data-testid="stMainBlockContainer"] {padding: 1rem 1.5rem 2rem}'
            "</style>",
            unsafe_allow_html=True,
        )
        try:
            day = date.fromisoformat(requested_date) if requested_date else date.today()
        except ValueError:
            st.error("תאריך השירות בקישור אינו תקין.")
            return
        render_view(view, day, None, 15)
        return

    st.title("🚌 ניטור תחבורה ציבורית בישראל — תכנון (GTFS) מול ביצוע (SIRI)")

    with st.sidebar:
        st.header("סינון וניהול")
        if st.button("🔄 רענן נתונים", width="stretch"):
            st.cache_data.clear()

        try:
            dates = load_dates()
        except Exception as exc:
            st.error(f"שגיאה בהתחברות ל-PostgreSQL (analyst_ro): {exc}")
            return

        if not dates:
            st.warning("עדיין אין נתונים ב-dwh.agg_line_daily. המתן לסיום הריצה של Airflow.")
            return

        date_index = next((i for i, day in enumerate(dates) if str(day) == requested_date), 0)
        selected_date = st.selectbox("תאריך שירות", dates, index=date_index)
        ops_df = load_operators(selected_date)
        operator_options = [ALL_OPERATORS, *sorted(ops_df["operator_name"].dropna().tolist())]
        selected_op_label = st.selectbox("סינון לפי מפעיל", operator_options, index=0)
        selected_op = None if selected_op_label == ALL_OPERATORS else selected_op_label
        top_n = st.slider("מספר קווים בעייתיים להצגה", min_value=5, max_value=30, value=15)

        st.divider()
        st.caption("🔒 מחובר ל-PostgreSQL כמשתמש `analyst_ro` (קריאה בלבד על סכימת `dwh`).")

    kpis = load_kpis(selected_date, selected_op)
    render_kpis(kpis)

    tabs = st.tabs(list(TAB_LABELS.values()), default=TAB_LABELS.get(view))
    for name, tab in zip(TAB_LABELS, tabs, strict=True):
        with tab:
            render_view(name, selected_date, selected_op, top_n)


if __name__ == "__main__":
    main()
