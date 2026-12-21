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
    prepare_stop_map_rows,
    summarize_weekday_vs_weekend,
)

ALL_OPERATORS = "כל המפעילים"
ALL_LINES = "כל הקווים"

RTL_CSS = """
<style>
[data-testid="stAppViewContainer"],
[data-testid="stSidebar"] {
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
    return pd.DataFrame(fetch_live_line_speeds(limit=50))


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
    delta_str = f"\u200e{float(delta_min):+.1f}\u200e דק'" if delta_min is not None else "N/A"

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
        st.altair_chart(chart, use_container_width=True)
        st.dataframe(
            ops_df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "operator_name": st.column_config.TextColumn("מפעיל"),
                "planned_rides": st.column_config.NumberColumn("נסיעות מתוכננות", format="%d"),
                "missed_rides": st.column_config.NumberColumn("נסיעות חסרות", format="%d"),
                "missed_pct": st.column_config.NumberColumn("אחוז חסרות (%)", format="%.2f%%"),
                "avg_duration_delta_min": st.column_config.NumberColumn(
                    "חריגת משך ממוצעת (דק')", format="%.1f"
                ),
            },
        )

    st.divider()
    st.subheader("הקווים הבעייתיים ביותר (לפחות 5 נסיעות מתוכננות)")
    if worst_df.empty:
        st.info("אין קווים העומדים בסף הסינון לתאריך זה.")
    else:
        st.dataframe(
            worst_df,
            use_container_width=True,
            hide_index=True,
            column_config={
                "operator_name": st.column_config.TextColumn("מפעיל"),
                "line_number": st.column_config.TextColumn("קו"),
                "route_name": st.column_config.TextColumn("מסלול"),
                "planned_rides": st.column_config.NumberColumn("מתוכננות", format="%d"),
                "missed_rides": st.column_config.NumberColumn("חסרות", format="%d"),
                "missed_pct": st.column_config.NumberColumn("% חסרות", format="%.2f%%"),
                "avg_duration_delta_min": st.column_config.NumberColumn(
                    "חריגת משך (דק')", format="%.1f"
                ),
                "avg_speed_kmh": st.column_config.NumberColumn(
                    "מהירות ממוצעת (קמ״ש)", format="%.1f"
                ),
            },
        )


def render_hourly(hourly_df: pd.DataFrame) -> None:
    st.subheader("פילוח שעתי — נסיעות חסרות וחריגת משך נסיעה")
    if hourly_df.empty:
        st.info("אין נתונים שעתיים לתאריך זה.")
        return

    col_left, col_right = st.columns(2)
    with col_left:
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
            .properties(height=320, title="אחוז אי-ביצוע לפי שעה")
        )
        st.altair_chart(missed_chart, use_container_width=True)

    with col_right:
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
            .properties(height=320, title="חריגת משך נסיעה ממוצעת (בפועל פחות תכנון)")
        )
        st.altair_chart(delta_chart, use_container_width=True)

    st.dataframe(
        hourly_df,
        use_container_width=True,
        hide_index=True,
        column_config={
            "hour": st.column_config.NumberColumn("שעה", format="%02d:00"),
            "planned_rides": st.column_config.NumberColumn("מתוכננות", format="%d"),
            "missed_rides": st.column_config.NumberColumn("חסרות", format="%d"),
            "missed_pct": st.column_config.NumberColumn("% חסרות", format="%.2f%%"),
            "avg_duration_delta_min": st.column_config.NumberColumn(
                "חריגת משך ממוצעת (דק')", format="%.1f"
            ),
        },
    )


def render_live_tab(operator: str | None) -> None:
    st.subheader("מפת אוטובוסים חיה (Elasticsearch — poc-transit-buses)")
    buses_df = load_live_buses(operator)
    if buses_df.empty:
        st.warning("לא נמצאו נקודות GPS חיות ב-Elasticsearch. ודא ש-bus-producer ו-es-sink רצים.")
    else:
        status_counts = buses_df["traffic_status"].value_counts()
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("אוטובוסים ייחודיים במפה", f"{len(buses_df):,}")
        m2.metric("זורם (FLOWING)", int(status_counts.get("FLOWING", 0)))
        m3.metric("עמוס (CONGESTED)", int(status_counts.get("CONGESTED", 0)))
        m4.metric("עומד (STOPPED)", int(status_counts.get("STOPPED", 0)))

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
    st.subheader("מדדי מהירות בחלונות 5 דקות (Spark Structured Streaming)")
    speeds_df = load_live_speeds()
    if speeds_df.empty:
        st.info("עדיין אין חלונות 5 דקות ב-poc-transit-line-speed.")
    else:
        st.dataframe(speeds_df, use_container_width=True, hide_index=True)


def render_stop_delays(stops_df: pd.DataFrame, top_n: int) -> None:
    st.subheader("איחורי הגעה ברמת התחנה (dwh.v_stop_delays)")
    if stops_df.empty:
        st.info("אין נתוני איחור תחנות לתאריך או למפעיל שנבחרו (סף מינימום: 5 תצפיות GPS לתחנה).")
        return

    line_options = [ALL_LINES, *sorted(stops_df["line_number"].dropna().astype(str).unique())]
    selected_line = st.selectbox("סינון לפי קו (אופציונלי)", line_options, index=0)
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
    m2.metric("איחור הגעה ממוצע", f"\u200e{avg_delay:+.1f}\u200e דק'")
    m3.metric("איחור P90 ממוצע", f"\u200e{avg_p90:+.1f}\u200e דק'")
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
    st.altair_chart(chart, use_container_width=True)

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
    st.dataframe(
        filtered[table_cols],
        use_container_width=True,
        hide_index=True,
        column_config={
            "operator_name": st.column_config.TextColumn("מפעיל"),
            "line_number": st.column_config.TextColumn("קו"),
            "stop_code": st.column_config.NumberColumn("מק״ט תחנה", format="%d"),
            "stop_name": st.column_config.TextColumn("שם תחנה"),
            "city": st.column_config.TextColumn("עיר"),
            "valid_delay_stops": st.column_config.NumberColumn("תצפיות", format="%d"),
            "avg_delay_min": st.column_config.NumberColumn("איחור ממוצע (דק')", format="%.1f"),
            "p90_delay_min": st.column_config.NumberColumn("איחור P90 (דק')", format="%.1f"),
            "on_time_pct": st.column_config.NumberColumn("בזמן (%)", format="%.1f%%"),
            "late_5m_pct": st.column_config.NumberColumn("איחור >5 דק' (%)", format="%.1f%%"),
        },
    )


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
        f"\u200e{avg_stop_delay:+.1f}\u200e דק'" if avg_stop_delay is not None else "N/A"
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
            "האיחור. הריצו את היום מחדש בעוד יומיים."
        )
    if int(trends_df["lines_all_days"].max()) > int(trends_df["analyzed_lines"].max()):
        st.caption(
            "בכל יום נותחה קבוצת קווים אחרת (הקווים העמוסים של אותו יום), ולכן ההשוואה בין "
            "ימים היא בקירוב. לקבוצת קווים קבועה הגדירו BATCH_LINE_REFS."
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
        st.altair_chart(missed_chart, use_container_width=True)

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
            st.altair_chart(delay_chart, use_container_width=True)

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
        .properties(height=250, title="היקף נסיעות מתוכננות לפי יום (ימי חול מול סוף שבוע)")
    )
    st.altair_chart(volume_chart, use_container_width=True)

    summary_rows = summarize_weekday_vs_weekend(trends_df.to_dict(orient="records"))
    if summary_rows:
        st.subheader("השוואת ימי חול מול סוף שבוע")
        st.dataframe(
            pd.DataFrame(summary_rows),
            use_container_width=True,
            hide_index=True,
            column_config={
                "period_type": st.column_config.TextColumn("סוג יום"),
                "days": st.column_config.NumberColumn("ימים", format="%d"),
                "avg_daily_planned": st.column_config.NumberColumn(
                    "ממוצע נסיעות ליום", format="%d"
                ),
                "missed_pct": st.column_config.NumberColumn("% חסרות", format="%.2f%%"),
                "avg_duration_delta_min": st.column_config.NumberColumn(
                    "חריגת משך (דק')", format="%.1f"
                ),
                "avg_stop_delay_min": st.column_config.NumberColumn(
                    "איחור תחנות (דק')", format="%.1f"
                ),
            },
        )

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
    st.dataframe(
        trends_df[table_cols],
        use_container_width=True,
        hide_index=True,
        column_config={
            "date_str": st.column_config.TextColumn("תאריך"),
            "day_name": st.column_config.TextColumn("יום"),
            "day_type": st.column_config.TextColumn("סוג יום"),
            "analyzed_lines": st.column_config.NumberColumn("קווים", format="%d"),
            "planned_rides": st.column_config.NumberColumn("מתוכננות", format="%d"),
            "executed_rides": st.column_config.NumberColumn("בוצעו", format="%d"),
            "missed_rides": st.column_config.NumberColumn("חסרות", format="%d"),
            "missed_pct": st.column_config.NumberColumn("% חסרות", format="%.2f%%"),
            "avg_duration_delta_min": st.column_config.NumberColumn(
                "חריגת משך (דק')", format="%.1f"
            ),
            "stop_coverage_pct": st.column_config.NumberColumn("כיסוי תחנות (%)", format="%.1f%%"),
            "avg_stop_delay_min": st.column_config.NumberColumn("איחור תחנות (דק')", format="%.1f"),
            "stop_on_time_pct": st.column_config.NumberColumn("תחנות בזמן (%)", format="%.1f%%"),
        },
    )


def main() -> None:
    st.markdown(RTL_CSS, unsafe_allow_html=True)
    st.title("🚌 ניטור תחבורה ציבורית בישראל — תכנון (GTFS) מול ביצוע (SIRI)")

    with st.sidebar:
        st.header("סינון וניהול")
        if st.button("🔄 רענן נתונים", use_container_width=True):
            st.cache_data.clear()

        try:
            dates = load_dates()
        except Exception as exc:
            st.error(f"שגיאה בהתחברות ל-PostgreSQL (analyst_ro): {exc}")
            return

        if not dates:
            st.warning("עדיין אין נתונים ב-dwh.agg_line_daily. המתן לסיום הריצה של Airflow.")
            return

        selected_date = st.selectbox("תאריך שירות", dates, index=0)
        ops_df = load_operators(selected_date)
        operator_options = [ALL_OPERATORS, *sorted(ops_df["operator_name"].dropna().tolist())]
        selected_op_label = st.selectbox("סינון לפי מפעיל", operator_options, index=0)
        selected_op = None if selected_op_label == ALL_OPERATORS else selected_op_label
        top_n = st.slider("מספר קווים בעייתיים להצגה", min_value=5, max_value=30, value=15)

        st.divider()
        st.caption("🔒 מחובר ל-PostgreSQL כמשתמש `analyst_ro` (קריאה בלבד על סכימת `dwh`).")

    kpis = load_kpis(selected_date, selected_op)
    render_kpis(kpis)

    tab_ops, tab_stops, tab_trends, tab_hourly, tab_live = st.tabs(
        [
            "📊 מפעילים וקווים בעייתיים",
            "🚏 איחורים ברמת התחנה",
            "📈 מגמות רב-יומיות",
            "⏰ פילוח שעתי",
            "🗺️ מפה חיה ו-Spark Streaming",
        ]
    )

    with tab_ops:
        worst_df = load_worst_lines(selected_date, selected_op, top_n)
        render_operators_and_lines(ops_df, worst_df)

    with tab_stops:
        stops_df = load_stop_delays(selected_date, selected_op)
        render_stop_delays(stops_df, top_n)

    with tab_trends:
        trends_df = load_daily_trends(selected_op)
        render_weekly_trends(trends_df)

    with tab_hourly:
        hourly_df = load_hourly(selected_date, selected_op)
        render_hourly(hourly_df)

    with tab_live:
        render_live_tab(selected_op)


if __name__ == "__main__":
    main()
