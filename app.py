import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import psycopg2

# ============================================================================
# IPSD Final Project — Time-Windowed Cloud Data Platform (Group X)
# Role 3: Dashboard & Cloud Deployment Engineer
# ============================================================================
st.set_page_config(
    page_title="Earthquake Analytics Platform (UTC)",
    page_icon="🌍",
    layout="wide"
)

MAG_ORDER   = ["Minor", "Light", "Moderate", "Strong"]
DEPTH_ORDER = ["Shallow", "Intermediate", "Deep"]
DOW_ORDER   = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


@st.cache_data(ttl=300, show_spinner="Memuat data dari Supabase PostgreSQL...")
def load_warehouse_data():
    if "SUPABASE_DB_URL" not in st.secrets:
        raise KeyError("Secret 'SUPABASE_DB_URL' tidak ditemukan di Streamlit Secrets.")

    conn = psycopg2.connect(st.secrets["SUPABASE_DB_URL"])
    try:
        df_fact = pd.read_sql(
            "SELECT * FROM earthquakes_clean ORDER BY event_time_utc DESC;",
            conn
        )
        df_sum_mag = pd.read_sql(
            "SELECT * FROM summary_magnitude ORDER BY event_count DESC;",
            conn
        )
        df_sum_depth = pd.read_sql(
            "SELECT * FROM summary_depth ORDER BY event_count DESC;",
            conn
        )
        df_sum_geo = pd.read_sql(
            "SELECT * FROM summary_geography ORDER BY event_count DESC LIMIT 20;",
            conn
        )
        df_quarantine = pd.read_sql(
            """
            SELECT quarantine_id, run_id, event_id, rejection_reason, quarantined_at
            FROM earthquakes_quarantine
            ORDER BY quarantined_at DESC
            LIMIT 1000;
            """,
            conn
        )
        df_audit = pd.read_sql(
            "SELECT * FROM pipeline_run_audit ORDER BY executed_at DESC LIMIT 30;",
            conn
        )
    finally:
        conn.close()

    if not df_fact.empty:
        df_fact["event_time_utc"] = pd.to_datetime(df_fact["event_time_utc"], utc=True)
        df_fact["utc_date"]       = pd.to_datetime(df_fact["utc_date"]).dt.date
        df_fact["alert_level"]    = df_fact["alert_level"].fillna("none").astype(str)
        df_fact["event_type"]     = df_fact["event_type"].fillna("unknown").astype(str)
        df_fact["region"]         = df_fact["region"].fillna("Unknown Region").astype(str)
        df_fact["tsunami_flag"]   = df_fact["tsunami_flag"].fillna(0).astype(int)
        df_fact["significance"]   = df_fact["significance"].fillna(0).astype(int)

    return df_fact, df_sum_mag, df_sum_depth, df_sum_geo, df_quarantine, df_audit


# --- HEADER ---
st.title("Global Earthquake Time-Windowed Cloud Data Platform")
st.caption(
    "End-to-End Cloud Data Platform: USGS REST API (UTC Chunked) → PySpark Quality Gates (Colab) → "
    "Supabase PostgreSQL (IPv4 Session Pooler) → Streamlit Community Cloud"
)

try:
    df, df_sum_mag, df_sum_depth, df_sum_geo, df_quarantine, df_audit = load_warehouse_data()
except Exception as err:
    st.error(f"Gagal terhubung ke Supabase PostgreSQL: {err}")
    st.info(
        "Pastikan `SUPABASE_DB_URL` (IPv4 Session Pooler) sudah dikonfigurasi pada "
        "Streamlit Cloud → Settings → Secrets dan script `schema.sql` + `etl_pipeline.ipynb` telah dijalankan."
    )
    st.stop()

if df.empty:
    st.warning("Tabel `earthquakes_clean` masih kosong. Jalankan `etl_pipeline.ipynb` di Google Colab terlebih dahulu.")
    st.stop()

# ============================================================================
# SIDEBAR FILTERS (UTC Date/Hour, Geography, Magnitude, Depth, Domain Risk)
# ============================================================================
st.sidebar.header("Filter Analitik (UTC)")

if st.sidebar.button("Refresh Data Warehouse", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

# 1. Rentang Tanggal & Jam UTC
min_date, max_date = df["utc_date"].min(), df["utc_date"].max()
date_range = st.sidebar.date_input(
    "Rentang Tanggal (UTC)",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date
)
hour_range = st.sidebar.slider("Rentang Jam (UTC)", 0, 23, (0, 23))

# 2. Negara / Wilayah (searchable multi-select)
regions = sorted(df["region"].unique().tolist())
selected_regions = st.sidebar.multiselect(
    "Negara / Wilayah (kosong = semua)",
    options=regions,
    default=[]
)

# 3. Magnitudo (slider numerik + multi-select kategorikal)
mag_min, mag_max = float(df["magnitude"].min()), float(df["magnitude"].max())
if mag_min == mag_max:
    mag_max = mag_min + 0.1
selected_mag = st.sidebar.slider(
    "Rentang Magnitudo",
    min_value=round(mag_min, 2),
    max_value=round(mag_max, 2),
    value=(round(mag_min, 2), round(mag_max, 2)),
    step=0.1
)
avail_mag_cats = [c for c in MAG_ORDER if c in df["magnitude_category"].unique()]
selected_mag_cats = st.sidebar.multiselect(
    "Kategori Magnitudo",
    options=avail_mag_cats,
    default=avail_mag_cats
)

# 4. Kedalaman (slider numerik + multi-select kategorikal)
depth_min, depth_max = float(df["depth_km"].min()), float(df["depth_km"].max())
if depth_min == depth_max:
    depth_max = depth_min + 1.0
selected_depth = st.sidebar.slider(
    "Rentang Kedalaman (km)",
    min_value=round(depth_min, 1),
    max_value=round(depth_max, 1),
    value=(round(depth_min, 1), round(depth_max, 1)),
    step=1.0
)
avail_depth_cats = [c for c in DEPTH_ORDER if c in df["depth_category"].unique()]
selected_depth_cats = st.sidebar.multiselect(
    "Zona Kedalaman",
    options=avail_depth_cats,
    default=avail_depth_cats
)

# 5. Filter Risiko Domain (Tsunami Flag, Alert Level, Event Type)
st.sidebar.subheader("Filter Risiko Domain")
tsunami_opt = st.sidebar.selectbox("Flag Tsunami", ["Semua", "Ya (1)", "Tidak (0)"])

avail_alerts = sorted(df["alert_level"].unique().tolist())
selected_alerts = st.sidebar.multiselect(
    "Level Alert (PAGER)",
    options=avail_alerts,
    default=avail_alerts
)

avail_types = sorted(df["event_type"].unique().tolist())
selected_types = st.sidebar.multiselect(
    "Tipe Event",
    options=avail_types,
    default=avail_types
)

# ============================================================================
# APPLY FILTERS
# ============================================================================
filtered = df.copy()

if isinstance(date_range, (tuple, list)) and len(date_range) == 2:
    filtered = filtered[
        (filtered["utc_date"] >= date_range[0]) &
        (filtered["utc_date"] <= date_range[1])
    ]

filtered = filtered[
    filtered["utc_hour"].between(hour_range[0], hour_range[1]) &
    filtered["magnitude"].between(selected_mag[0], selected_mag[1]) &
    filtered["magnitude_category"].isin(selected_mag_cats) &
    filtered["depth_km"].between(selected_depth[0], selected_depth[1]) &
    filtered["depth_category"].isin(selected_depth_cats) &
    filtered["alert_level"].isin(selected_alerts) &
    filtered["event_type"].isin(selected_types)
]

if selected_regions:
    filtered = filtered[filtered["region"].isin(selected_regions)]

if tsunami_opt == "Ya (1)":
    filtered = filtered[filtered["tsunami_flag"] == 1]
elif tsunami_opt == "Tidak (0)":
    filtered = filtered[filtered["tsunami_flag"] == 0]

# ============================================================================
# KPI SUMMARY CARDS (Filtered vs Total Database)
# ============================================================================
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Event Terfilter / Total DB", f"{len(filtered):,} / {len(df):,}")
k2.metric("Rata-rata Magnitudo", f"{filtered['magnitude'].mean():.2f}" if not filtered.empty else "-")
k3.metric("Magnitudo Maksimum", f"{filtered['magnitude'].max():.2f}" if not filtered.empty else "-")
k4.metric("Rata-rata Kedalaman", f"{filtered['depth_km'].mean():.1f} km" if not filtered.empty else "-")
k5.metric("Event Berpotensi Tsunami", f"{int(filtered['tsunami_flag'].sum()):,}" if not filtered.empty else "0")

st.divider()

# ============================================================================
# MULTI-VIEW ANALYTICS TABS
# ============================================================================
tab1, tab2, tab3, tab4 = st.tabs([
    "Peta & Tren Waktu (UTC)",
    "Distribusi & Lintas Dimensi",
    "Data Explorer",
    "Audit Pipeline & Quality Gate"
])

# --- TAB 1: MAP & TEMPORAL ---
with tab1:
    if filtered.empty:
        st.info("Tidak ada event yang cocok dengan kombinasi filter saat ini.")
    else:
        st.subheader("Peta Episentrum Interaktif (UTC)")
        map_df = filtered.copy()
        # Marker size aman (selalu positif meski magnitudo == 0)
        map_df["marker_size"] = np.maximum(map_df["magnitude"], 0.25)

        fig_map = px.scatter_geo(
            map_df,
            lat="latitude",
            lon="longitude",
            color="magnitude_category",
            category_orders={"magnitude_category": MAG_ORDER},
            size="marker_size",
            size_max=18,
            hover_name="place_raw",
            hover_data={
                "event_time_utc": True,
                "region": True,
                "magnitude": ":.2f",
                "depth_km": ":.1f",
                "depth_category": True,
                "tsunami_flag": True,
                "significance": True,
                "marker_size": False
            },
            projection="natural earth",
            color_discrete_map={
                "Minor": "#38bdf8",
                "Light": "#facc15",
                "Moderate": "#f97316",
                "Strong": "#ef4444"
            }
        )
        fig_map.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=470)
        st.plotly_chart(fig_map, use_container_width=True)

        col_t1, col_t2 = st.columns(2)
        with col_t1:
            st.subheader("Tren Harian Event (UTC)")
            daily = (
                filtered.groupby("utc_date", as_index=False)
                .agg(event_count=("event_id", "count"), avg_mag=("magnitude", "mean"))
            )
            fig_trend = px.line(
                daily, x="utc_date", y="event_count", markers=True,
                labels={"utc_date": "Tanggal (UTC)", "event_count": "Jumlah Event"}
            )
            st.plotly_chart(fig_trend, use_container_width=True)

        with col_t2:
            st.subheader("Pola Temporal: Hari vs Jam (UTC)")
            heat_df = (
                filtered.groupby(["day_of_week", "utc_hour"], as_index=False)
                .size()
                .rename(columns={"size": "event_count"})
            )
            heat_pivot = (
                heat_df.pivot(index="day_of_week", columns="utc_hour", values="event_count")
                .reindex(DOW_ORDER)
                .fillna(0)
            )
            fig_heat = px.imshow(
                heat_pivot,
                labels=dict(x="Jam UTC", y="Hari", color="Jumlah Event"),
                aspect="auto",
                color_continuous_scale="YlOrRd"
            )
            st.plotly_chart(fig_heat, use_container_width=True)

# --- TAB 2: DISTRIBUTIONS, GEOGRAPHY & CROSS-DIMENSIONAL ---
with tab2:
    if filtered.empty:
        st.info("Tidak ada event yang cocok dengan kombinasi filter saat ini.")
    else:
        col_a, col_b = st.columns(2)
        with col_a:
            st.subheader("Distribusi Kategori Magnitudo")
            mag_dist = (
                filtered["magnitude_category"].value_counts()
                .reindex(MAG_ORDER, fill_value=0)
                .reset_index()
            )
            mag_dist.columns = ["magnitude_category", "event_count"]
            fig_mag = px.bar(
                mag_dist, x="magnitude_category", y="event_count",
                color="magnitude_category", text_auto=True,
                labels={"magnitude_category": "Kategori Magnitudo", "event_count": "Jumlah Event"}
            )
            fig_mag.update_layout(showlegend=False)
            st.plotly_chart(fig_mag, use_container_width=True)

        with col_b:
            st.subheader("Distribusi Zona Kedalaman")
            dep_dist = (
                filtered["depth_category"].value_counts()
                .reindex(DEPTH_ORDER, fill_value=0)
                .reset_index()
            )
            dep_dist.columns = ["depth_category", "event_count"]
            fig_dep = px.bar(
                dep_dist, x="depth_category", y="event_count",
                color="depth_category", text_auto=True,
                labels={"depth_category": "Zona Kedalaman", "event_count": "Jumlah Event"}
            )
            fig_dep.update_layout(showlegend=False)
            st.plotly_chart(fig_dep, use_container_width=True)

        col_c, col_d = st.columns(2)
        with col_c:
            st.subheader("Top 15 Negara / Wilayah Terdampak")
            top_geo = filtered["region"].value_counts().head(15).reset_index()
            top_geo.columns = ["region", "event_count"]
            fig_geo = px.bar(
                top_geo.sort_values("event_count"),
                x="event_count", y="region", orientation="h", text_auto=True,
                labels={"event_count": "Jumlah Event", "region": "Negara / Wilayah"}
            )
            st.plotly_chart(fig_geo, use_container_width=True)

        with col_d:
            st.subheader("Lintas Dimensi: Kedalaman vs Magnitudo & Significance")
            fig_scatter = px.scatter(
                filtered,
                x="depth_km",
                y="magnitude",
                color="depth_category",
                category_orders={"depth_category": DEPTH_ORDER},
                size="significance",
                size_max=22,
                symbol="tsunami_flag",
                hover_name="place_raw",
                hover_data=["region", "significance", "tsunami_flag", "alert_level"],
                labels={"depth_km": "Kedalaman (km)", "magnitude": "Magnitudo"}
            )
            st.plotly_chart(fig_scatter, use_container_width=True)

        with st.expander("Lihat Pre-Aggregated Warehouse Summary Tables (Supabase)"):
            s1, s2 = st.columns(2)
            with s1:
                st.markdown("**`summary_magnitude`**")
                st.dataframe(df_sum_mag, use_container_width=True, hide_index=True)
            with s2:
                st.markdown("**`summary_depth`**")
                st.dataframe(df_sum_depth, use_container_width=True, hide_index=True)
            st.markdown("**`summary_geography` (Top 20)**")
            st.dataframe(df_sum_geo, use_container_width=True, hide_index=True)

# --- TAB 3: SEARCHABLE DATA EXPLORER ---
with tab3:
    st.subheader("Searchable Data Explorer")
    search_q = st.text_input("Cari berdasarkan lokasi (`place_raw`), wilayah (`region`), atau `event_id`:")
    if search_q:
        explorer_df = filtered[
            filtered["place_raw"].str.contains(search_q, case=False, na=False) |
            filtered["region"].str.contains(search_q, case=False, na=False) |
            filtered["event_id"].str.contains(search_q, case=False, na=False)
        ]
    else:
        explorer_df = filtered

    st.caption(f"Menampilkan {len(explorer_df):,} baris dari {len(filtered):,} event terfilter.")
    st.dataframe(explorer_df, use_container_width=True, hide_index=True)

    csv_bytes = explorer_df.to_csv(index=False).encode("utf-8")
    st.download_button(
        label="Unduh Data Terfilter (.csv)",
        data=csv_bytes,
        file_name="earthquakes_filtered_utc.csv",
        mime="text/csv"
    )

# --- TAB 4: PIPELINE RUN-AUDIT & QUARANTINE ---
with tab4:
    st.subheader("Riwayat Eksekusi Pipeline (`pipeline_run_audit`)")
    if df_audit.empty:
        st.info("Belum ada riwayat run di tabel `pipeline_run_audit`.")
    else:
        latest = df_audit.iloc[0]
        a1, a2, a3, a4 = st.columns(4)
        a1.metric("Total Run Tercatat", f"{len(df_audit):,}")
        a2.metric("Status Run Terakhir", str(latest["status"]))
        a3.metric("Clean / Raw Terakhir", f"{int(latest['clean_count']):,} / {int(latest['raw_count']):,}")
        a4.metric("Durasi Terakhir", f"{float(latest['execution_duration_sec']):.2f} dtk")
        st.dataframe(df_audit, use_container_width=True, hide_index=True)

    st.divider()
    st.subheader("Ringkasan Data Quality Quarantine (`earthquakes_quarantine`)")
    if df_quarantine.empty:
        st.info("Tidak ada record quarantine yang tercatat.")
    else:
        q_dist = df_quarantine["rejection_reason"].value_counts().reset_index()
        q_dist.columns = ["rejection_reason", "rejected_count"]
        fig_q = px.bar(
            q_dist, x="rejected_count", y="rejection_reason", orientation="h", text_auto=True,
            labels={"rejected_count": "Jumlah Record Ditolak", "rejection_reason": "Alasan Penolakan"}
        )
        st.plotly_chart(fig_q, use_container_width=True)
        st.dataframe(df_quarantine.head(100), use_container_width=True, hide_index=True)
