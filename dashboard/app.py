import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px

st.set_page_config(page_title="CinéWorld Analytics", page_icon="", layout="wide")

@st.cache_data(ttl=60)
def load_data():
    conn = psycopg2.connect(
        dbname="cineworld_db", user="admin", password="adminpassword",
        host="localhost", port="5432"
    )
    query = "SELECT * FROM gold_business_intelligence"
    df = pd.read_sql(query, conn)
    conn.close()
    return df

st.title("Executive Dashboard - CinéWorld Analytics")
st.markdown("---")

data = load_data()

revenue_by_cinema = data.groupby('cinema_name')['revenue'].sum().reset_index()
fig_cinema = px.bar(revenue_by_cinema, x='cinema_name', y='revenue', 
                    title='Total Revenue by Cinema Location', 
                    color='cinema_name', template='plotly_dark',
                    labels={'cinema_name': 'Cinema', 'revenue': 'Revenue ($)'})

tickets_by_format = data.groupby('movie_format')['tickets_sold'].sum().reset_index()
fig_format = px.pie(tickets_by_format, names='movie_format', values='tickets_sold', 
                    title='Ticket Sales Distribution by Format', 
                    hole=0.4, template='plotly_dark')

top_movies = data.groupby('movie_title')['revenue'].sum().nlargest(5).reset_index()
fig_movies = px.bar(top_movies, x='revenue', y='movie_title', orientation='h',
                    title='Top 5 Grossing Movies', 
                    color='revenue', template='plotly_dark',
                    labels={'movie_title': 'Movie', 'revenue': 'Revenue ($)'})
fig_movies.update_layout(yaxis={'categoryorder':'total ascending'})

city_cinema_rev = data.groupby(['cinema_city', 'cinema_name'])['revenue'].sum().reset_index()
fig_treemap = px.treemap(city_cinema_rev, 
                         path=[px.Constant("All Locations"), 'cinema_city', 'cinema_name'], 
                         values='revenue',
                         title='Revenue Breakdown by City & Cinema',
                         template='plotly_dark',
                         color='revenue',
                         color_continuous_scale='Viridis')

col1, col2 = st.columns(2)
with col1:
    st.plotly_chart(fig_cinema, use_container_width=True)
with col2:
    st.plotly_chart(fig_format, use_container_width=True)

st.markdown("<br>", unsafe_allow_html=True)

col3, col4 = st.columns(2)
with col3:
    st.plotly_chart(fig_movies, use_container_width=True)
with col4:
    st.plotly_chart(fig_treemap, use_container_width=True)