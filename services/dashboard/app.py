import streamlit as st
import duckdb
import plotly.express as px
import pandas as pd
import time

# ---------------------------------------------------------
# Page Configuration & Styling
# ---------------------------------------------------------
st.set_page_config(
    page_title="FRAUD COMMAND CENTER | Enigma Saison 6", 
    layout="wide", 
    initial_sidebar_state="expanded"
)

st.markdown("""
<style> 
    .big-font { font-size: 20px !important; font-weight: bold; } 
    .stMetric { border: 1px solid #ddd; padding: 10px; border-radius: 5px; } 
</style>
""", unsafe_allow_html=True)

# ---------------------------------------------------------
# Connection Logic with Auto-Retry
# ---------------------------------------------------------
@st.cache_resource
def get_warehouse_conn():
    """Opens connection in read-only mode to allow concurrent orchestration."""
    return duckdb.connect("data/fraud_warehouse.duckdb", read_only=True)

def run_query_safe(query):
    """Executes query and handles potential connection drops during DB updates."""
    try:
        conn = get_warehouse_conn()
        return conn.execute(query).df()
    except (duckdb.ConnectionException, duckdb.InternalException, duckdb.CatalogException):
        # Clear cache and retry once if the DB was locked/restarted by the orchestrator
        st.cache_resource.clear()
        time.sleep(1) 
        conn = get_warehouse_conn()
        return conn.execute(query).df()

# ---------------------------------------------------------
# Application Header
# ---------------------------------------------------------
col_header_1, col_header_2 = st.columns([1, 4])
with col_header_1:
    st.image("https://img.icons8.com/color/144/security-checked.png")
with col_header_2:
    st.title("🚨 Real-Time Fraud Intelligence Platform")
    st.caption("Monitoring Live Transaction Streams from Redpanda & MinIO Lakehouse")

# ---------------------------------------------------------
# Sidebar & Pipeline Status
# ---------------------------------------------------------
try:
    # Use .fetchone() logic for the simple health check
    health_data = run_query_safe("SELECT COUNT(*), CURRENT_TIMESTAMP FROM gold_features").values[0]
    total_records = health_data[0]
    last_sync_ts = health_data[1]

    st.sidebar.markdown("<p class='big-font'>Pipeline Status</p>", unsafe_allow_html=True)
    st.sidebar.success(f"Warehouse Live | {total_records} Records Ingested")
    st.sidebar.caption(f"Last Sync: {last_sync_ts.strftime('%H:%M:%S')}")
except Exception:
    st.sidebar.error("Warehouse Syncing...")
    st.stop() # Pause rendering until DB is available

viz_theme = st.sidebar.selectbox("Dashboard Theme", ["Plasma", "Inferno", "Viridis", "Tropic"])

# ---------------------------------------------------------
# Main KPI Metrics
# ---------------------------------------------------------
st.subheader("Key Risk Indicators (KRIs)")
stats = run_query_safe("""
    SELECT 
        COUNT(*) as total, 
        SUM(is_fraud) as fraud,
        AVG(amount) as avg_amt, 
        SUM(CASE WHEN is_burst_tx=1 THEN 1 ELSE 0 END) as burst
    FROM gold_features
""").iloc[0]

col1, col2, col3, col4 = st.columns(4)
col1.metric("Total Streamed Volume", stats['total'], delta="+15k rec/hr") 
col2.metric("Detected Fraud Events", int(stats['fraud']), delta=f"{int(stats['fraud']//2)} events", delta_color="inverse")
col3.metric("Avg Transaction Size", f"${stats['avg_amt']:.2f}", delta="-2%")
col4.metric("Rapid 'Burst' Swipes", int(stats['burst']), delta="High Risk", delta_color="off")

st.markdown("---")

# ---------------------------------------------------------
# Advanced Visualizations
# ---------------------------------------------------------
viz_col1, viz_col2 = st.columns([3, 2])

with viz_col1:
    st.subheader("🌐 Fraud Origination Map (US)")
    geo_df = run_query_safe("""
        SELECT us_state, COUNT(*) as fraud_count 
        FROM gold_features 
        WHERE is_fraud=1 
        GROUP BY us_state
    """)
    
    fig_map = px.choropleth(geo_df, 
        locations='us_state', locationmode="USA-states", color='fraud_count',
        scope="usa", color_continuous_scale=viz_theme,
        title="Fraud Events by Simulated IP State"
    )
    st.plotly_chart(fig_map, width='stretch')

with viz_col2:
    st.subheader("⏱️ Temporal Peak (Fraud vs Time)")
    hourly_df = run_query_safe("""
        SELECT hour_of_day, AVG(is_fraud) as fraud_rate
        FROM gold_features
        GROUP BY hour_of_day
        ORDER BY hour_of_day
    """)
    fig_line = px.line(hourly_df, x='hour_of_day', y='fraud_rate', 
        template="seaborn", markers=True, color_discrete_sequence=['#FF4B4B'],
        labels={'fraud_rate': 'Fraud Probability (0-1)'}
    )
    st.plotly_chart(fig_line, width='stretch')

st.markdown("---")

kri_col1, kri_col2 = st.columns(2)

with kri_col1:
    st.subheader("🛍️ High-Risk Merchant Categories")
    cat_df = run_query_safe("""
        SELECT category, SUM(is_fraud) as fraud_cases, AVG(amount) as avg_amt
        FROM gold_features GROUP BY category ORDER BY fraud_cases DESC
    """)
    fig_bar = px.bar(cat_df, x='category', y='fraud_cases', color='avg_amt',
        text_auto='.2s', color_continuous_scale=viz_theme, template="seaborn",
        labels={'avg_amt': 'Avg Spend ($)'}
    )
    fig_bar.update_traces(textfont_size=12, textangle=0, textposition="outside", cliponaxis=False)
    st.plotly_chart(fig_bar, width='stretch')

with kri_col2:
    st.subheader("🕵️ Behavior Scatter: Amount vs Velocity")
    scatter_df = run_query_safe("SELECT amount, tx_velocity_1h, is_fraud FROM gold_features")
    fig_scatter = px.scatter(
        scatter_df, x="tx_velocity_1h", y="amount", 
        color="is_fraud", title="High Amount + High Velocity = High Risk",
        color_discrete_sequence=['#4B4BFF', '#FF4B4B'], opacity=0.7,
        labels={'is_fraud': 'Fraud Label (1=Yes)', 'tx_velocity_1h': 'Transactions (Last 1h)'}
    )
    st.plotly_chart(fig_scatter, width='stretch')
