import streamlit as st
import psycopg2
import pandas as pd
import plotly.graph_objects as go
import time
from datetime import datetime

st.set_page_config(page_title="Crypto Real-Time Analytics", layout="wide")

@st.cache_resource
def get_db_connection():
    return psycopg2.connect(
        dbname='crypto_analytics',
        user='pujitha',
        host='localhost'
    )

def fetch_latest_prices():
    conn = get_db_connection()
    query = """
        SELECT DISTINCT ON (product_id) 
            product_id, price, timestamp
        FROM raw_prices
        ORDER BY product_id, timestamp DESC
    """
    df = pd.read_sql(query, conn)
    return df

def fetch_price_history(product_id, hours=1):
    conn = get_db_connection()
    query = """
        SELECT timestamp, price 
        FROM raw_prices
        WHERE product_id = %s 
        AND timestamp > NOW() - INTERVAL '%s hours'
        ORDER BY timestamp
    """
    df = pd.read_sql(query, conn, params=(product_id, hours))
    return df

def fetch_aggregates():
    conn = get_db_connection()
    query = """
        SELECT * FROM price_aggregates_1min
        ORDER BY window_start DESC
        LIMIT 10
    """
    df = pd.read_sql(query, conn)
    return df

st.title("Real-Time Cryptocurrency Analytics Pipeline")
st.markdown("*Live data from Coinbase*")

st.sidebar.header("Settings")
auto_refresh = st.sidebar.checkbox("Auto-refresh (5s)", value=True)
hours_to_show = st.sidebar.slider("Hours of history", 1, 24, 1)

placeholder = st.empty()

refresh_count = 0
while auto_refresh:
    with placeholder.container():
        
        st.header("Current Prices")
        
        try:
            latest = fetch_latest_prices()
            
            if not latest.empty:
                cols = st.columns(len(latest))
                for idx, row in latest.iterrows():
                    with cols[idx]:
                        st.metric(
                            label=row['product_id'],
                            value=f"${row['price']:,.2f}",
                            delta=f"Updated: {row['timestamp'].strftime('%H:%M:%S')}"
                        )
            else:
                st.warning("No data yet. Make sure producer and consumer are running!")
                
        except Exception as e:
            st.error(f"Error fetching prices: {e}")
        
        st.header(f"Price Trends (Last {hours_to_show} Hour{'s' if hours_to_show > 1 else ''})")
        
        try:
            if not latest.empty:
                for product in latest['product_id']:
                    history = fetch_price_history(product, hours_to_show)
                    
                    if not history.empty:
                        fig = go.Figure()
                        fig.add_trace(go.Scatter(
                            x=history['timestamp'],
                            y=history['price'],
                            mode='lines',
                            name=product,
                            line=dict(width=2)
                        ))
                        
                        fig.update_layout(
                            title=f"{product} Price Movement",
                            xaxis_title="Time",
                            yaxis_title="Price (USD)",
                            height=300,
                            template="plotly_dark"
                        )
                        
                        st.plotly_chart(fig, use_container_width=True)
        except Exception as e:
            st.error(f"Error creating charts: {e}")
        
        st.header("1-Minute Aggregates")
        try:
            aggs = fetch_aggregates()
            if not aggs.empty:
                st.dataframe(aggs, use_container_width=True)
        except Exception as e:
            st.error(f"Error fetching aggregates: {e}")
        
        st.markdown("---")
        refresh_count += 1
        st.caption(f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | Refresh #{refresh_count}")
    
    time.sleep(5)

if not auto_refresh:
    with placeholder.container():
        st.info("Auto-refresh is OFF. Turn it on in the sidebar.")