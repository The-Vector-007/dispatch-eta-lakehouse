import os
from typing import Any

import httpx
import pandas as pd
import streamlit as st

API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000").rstrip("/")
DEFAULT_ZONES = ["zone_001", "zone_002", "zone_003"]
VEHICLES = ["car", "scooter", "bicycle"]
CUISINES = ["indian", "italian", "chinese", "mexican", "american", "thai"]

st.set_page_config(
    page_title="Dispatch ETA Lakehouse — Ops Dashboard",
    layout="wide",
)


@st.cache_resource
def get_http_client(base_url: str) -> httpx.Client:
    return httpx.Client(base_url=base_url, timeout=5.0)


def api_get(client: httpx.Client, path: str, params: dict[str, Any] | None = None) -> tuple[Any | None, str | None]:
    try:
        resp = client.get(path, params=params)
        if resp.status_code == 404:
            return None, None
        resp.raise_for_status()
        return resp.json(), None
    except httpx.HTTPError as exc:
        return None, str(exc)


def api_post(client: httpx.Client, path: str, payload: dict[str, Any]) -> tuple[Any | None, str | None]:
    try:
        resp = client.post(path, json=payload)
        resp.raise_for_status()
        return resp.json(), None
    except httpx.HTTPError as exc:
        return None, str(exc)


# --- Sidebar: Connection & Service Health ---
with st.sidebar:
    st.title("Dispatch Ops")
    api_url = st.text_input("FastAPI base URL", value=API_BASE_URL).rstrip("/")
    auto_refresh = st.toggle("Auto-refresh live Redis (5s)", value=True)

    client = get_http_client(api_url)
    health, health_err = api_get(client, "/health")

    st.divider()
    if health_err or not health:
        st.error("API unreachable")
        st.caption(health_err or "Start the server with `make serve`.")
        st.stop()

    redis_ok = health.get("redis_connected", False)
    if redis_ok:
        st.success("API & Redis connected")
    else:
        st.warning("API up — Redis disconnected")

    st.caption(f"Model Delta version: `v{health['model_delta_version']}`")
    st.caption(f"Features: `{health['feature_count']}`")
    st.caption(f"Trained (UTC): `{health['model_trained_at_utc'][:19]}`")

    if st.button("Reload analytics", width="stretch"):
        st.rerun()


st.title("Dispatch ETA Lakehouse — Operations Dashboard")

tab_live, tab_kpis, tab_menu = st.tabs(
    ["Live dispatch & ETA", "Zone daily KPIs", "Menu & fulfillment"]
)


# --- Tab 1: Live Redis State + Interactive ETA Estimator ---
with tab_live:
    refresh_interval = 5 if auto_refresh else None

    @st.fragment(run_every=refresh_interval)
    def render_live_zones() -> None:
        st.subheader("Live zone supply & demand (Redis 15m window)")
        cols = st.columns(len(DEFAULT_ZONES))
        any_cached = False

        for col, zone_id in zip(cols, DEFAULT_ZONES):
            data, err = api_get(client, f"/features/live/{zone_id}")
            with col.container(border=True):
                st.markdown(f"**{zone_id}**")
                if err:
                    st.error(err)
                    continue
                if not data:
                    st.info("Cache cold (TTL expired)")
                    continue

                any_cached = True
                f = data["features"]
                ttl = data["ttl_seconds"]

                m1, m2 = st.columns(2)
                m1.metric("Active dashers", f.get("zone_active_dashers_15m", "0"))
                m2.metric("Available", f.get("zone_available_dashers_15m", "0"))

                m3, m4 = st.columns(2)
                m3.metric("Orders (15m)", f.get("zone_recent_orders_15m", "0"))
                ratio = f.get("zone_demand_supply_ratio")
                m4.metric("Demand / supply", f"{float(ratio):.2f}" if ratio else "N/A")

                util = f.get("zone_utilization_rate_15m")
                util_str = f"{float(util) * 100:.1f}%" if util else "N/A"
                st.caption(f"Utilization: `{util_str}` · Redis TTL: `{ttl}s`")

        if not any_cached:
            st.caption(
                "No active Redis hashes found. Start `python -m engines.spark.jobs.online_features` "
                "and `make produce` to stream live supply/demand."
            )

    render_live_zones()

    st.divider()
    st.subheader("Live ETA estimator (`POST /predict/eta`)")

    with st.form("eta_form"):
        c1, c2, c3 = st.columns(3)
        zone_id = c1.selectbox("Zone", DEFAULT_ZONES)
        dasher_id = c2.text_input("Dasher ID", value="d_001")
        vehicle_type = c3.selectbox("Vehicle type", VEHICLES, index=1)

        c4, c5, c6 = st.columns(3)
        cuisine_type = c4.selectbox("Cuisine", CUISINES)
        prep_baseline = c5.number_input("Prep baseline (mins)", min_value=0.0, value=18.0, step=1.0)
        total_amount = c6.number_input("Order total ($)", min_value=0.0, value=42.5, step=2.5)

        submitted = st.form_submit_button("Predict ETA", type="primary")

    if submitted:
        payload = {
            "zone_id": zone_id,
            "dasher_id": dasher_id.strip(),
            "vehicle_type": vehicle_type,
            "cuisine_type": cuisine_type,
            "prep_time_baseline_mins": prep_baseline,
            "total_amount": total_amount,
        }
        result, err = api_post(client, "/predict/eta", payload)
        if err or not result:
            st.error(f"Prediction failed: {err}")
        else:
            lat = result["latency_ms"]
            hits = result["cache_hits"]

            r1, r2, r3, r4 = st.columns(4)
            r1.metric("Predicted delivery", f"{result['predicted_delivery_mins']:.2f} mins", border=True)
            r2.metric("Total latency", f"{lat['total']:.2f} ms", border=True)
            r3.metric(
                "Redis / model split",
                f"{lat['redis_fetch']:.2f} / {lat['model_inference']:.2f} ms",
                border=True,
            )
            r4.metric(
                "Redis cache hits",
                f"Zone: {'Hit' if hits['zone'] else 'Miss'} · Dasher: {'Hit' if hits['dasher'] else 'Miss'}",
                border=True,
            )

            with st.expander("Features sent to LightGBM"):
                st.json(result["features_used"])


# --- Tab 2: Gold Zone Daily KPIs (DuckDB delta_scan) ---
with tab_kpis:
    st.subheader("Zone daily dispatch KPIs (`gold/zone_daily_kpis`)")
    kpis, err = api_get(client, "/analytics/zones/kpis", params={"limit": 200})

    if err:
        st.error(f"Failed to load zone KPIs: {err}")
    elif not kpis:
        st.info("No rows in `gold/zone_daily_kpis`. Run `python -m engines.spark.jobs.gold` first.")
    else:
        kpi_df = pd.DataFrame(kpis)

        s1, s2, s3, s4 = st.columns(4)
        s1.metric("Total orders", f"{int(kpi_df['total_orders'].sum()):,}", border=True)
        s2.metric("Delivered", f"{int(kpi_df['delivered_orders'].sum()):,}", border=True)
        s3.metric("GMV", f"${kpi_df['gross_merchandise_value'].sum():,.2f}", border=True)
        s4.metric("Avg delivery", f"{kpi_df['avg_delivery_mins'].mean():.2f} mins", border=True)

        ch1, ch2 = st.columns(2)
        with ch1:
            st.markdown("**Average delivery vs. prep time by zone (mins)**")
            chart_df = kpi_df.groupby("zone_id")[["avg_prep_mins", "avg_delivery_mins"]].mean()
            st.bar_chart(chart_df)
        with ch2:
            st.markdown("**GMV by zone ($)**")
            gmv_df = kpi_df.groupby("zone_id")[["gross_merchandise_value"]].sum()
            st.bar_chart(gmv_df)

        st.dataframe(kpi_df, width="stretch", hide_index=True)


# --- Tab 3: Menu Performance & Order Fulfillment ---
with tab_menu:
    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader("Menu item performance")
        menu_rows, menu_err = api_get(client, "/analytics/menu/performance", params={"limit": 50})
        if menu_err:
            st.error(f"Failed to load menu metrics: {menu_err}")
        elif not menu_rows:
            st.info("No rows in `gold/menu_item_performance`.")
        else:
            menu_df = pd.DataFrame(menu_rows)
            sort_col = next(
                (c for c in ("total_revenue", "revenue", "units_sold", "total_quantity") if c in menu_df.columns),
                None,
            )
            if sort_col:
                menu_df = menu_df.sort_values(sort_col, ascending=False)
            st.dataframe(menu_df, width="stretch", hide_index=True)

    with col_right:
        st.subheader("Recent order fulfillment")
        zone_filter = st.selectbox("Filter by zone", ["All"] + DEFAULT_ZONES)
        params: dict[str, Any] = {"limit": 100}
        if zone_filter != "All":
            params["zone_id"] = zone_filter

        orders, orders_err = api_get(client, "/analytics/orders/fulfillment", params=params)
        if orders_err:
            st.error(f"Failed to load fulfillment records: {orders_err}")
        elif not orders:
            st.info("No rows in `gold/order_fulfillment`.")
        else:
            orders_df = pd.DataFrame(orders)
            st.dataframe(orders_df, width="stretch", hide_index=True)