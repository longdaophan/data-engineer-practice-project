"""
Page 3 — Metadata Catalog.

Shows: data dictionary, quarantine log.
"""
import pandas as pd
import streamlit as st
from sqlalchemy import text
from src.metadata.models import get_engine

st.set_page_config(page_title="Metadata Catalog", page_icon="📚", layout="wide")
st.title("📚 Metadata Catalog")

engine = get_engine()

def query_df(sql: str) -> pd.DataFrame:
    with engine.connect() as conn:
        result = conn.execute(text(sql))
        return pd.DataFrame(result.fetchall(), columns=result.keys())

tab1, tab2, tab3 = st.tabs(["Data Dictionary", "Quarantine Log", "Delta Table Stats"])

with tab1:
    st.subheader("Data Dictionary")
    search = st.text_input("Search columns (table name, column name, or keyword):")
    #with engine.connect() as conn:
    dd_df = query_df("""
        SELECT *
        FROM data_dictionary
        ORDER BY table_name, column_name
    """)
    if search:
        mask = (
            dd_df["table_name"].str.contains(search, case=False, na=False)
            | dd_df["column_name"].str.contains(search, case=False, na=False)
            | dd_df["description"].str.contains(search, case=False, na=False)
        )
        dd_df = dd_df[mask]
    st.dataframe(dd_df.drop(columns=["id", "last_updated"]), use_container_width=True)

with tab2:
    st.subheader("Quarantine Log")
    #with engine.connect() as conn:
    q_df = query_df("""
        SELECT *
        FROM quarantine_log
        ORDER BY quarantined_at DESC
        LIMIT 100
    """)
    st.dataframe(q_df, use_container_width=True)