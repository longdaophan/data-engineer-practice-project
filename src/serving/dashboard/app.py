"""
Streamlit dashboard entry point.
Run: streamlit run src/serving/dashboard/app.py
Pages are loaded from src/serving/dashboard/pages/.
"""
import streamlit as st

st.set_page_config(
    page_title="Nexlab — NYC Taxi Data Platform",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.sidebar.title("🚕 NYC Taxi Platform")
st.sidebar.markdown("**Phan Long Dao** | Nexlab DE Internship 2026")
st.sidebar.markdown("---")

st.title("NYC TLC Yellow Taxi — Data Platform")
st.markdown("""
Welcome to the Nexlab Data Engineering demo platform.

**Navigate using the sidebar:**
- 📊 **Business Insights** — Answer 3 key business questions with interactive charts
- 🔍 **Pipeline Observability** — Monitor job health, DQ scores, and data freshness
- 📚 **Metadata Catalog** — Browse the data dictionary and quarantine log
""")

col1, col2, col3 = st.columns(3)
with col1:
    st.metric("Dataset", "NYC TLC Yellow Taxi")
with col2:
    st.metric("Coverage", "2023 – 2025")
with col3:
    st.metric("Architecture", "Bronze → Silver → Gold")
