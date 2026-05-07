import streamlit as st
import json
from minio import Minio
from collections import Counter

# =========================
# CONFIG
# =========================
st.set_page_config(
    page_title="News Dashboard",
    page_icon="📊",
    layout="wide"
)

client = Minio(
    "localhost:9000",
    access_key="admin",
    secret_key="password123",
    secure=False
)

# =========================
# SIDEMENU
# =========================
st.sidebar.title("📂 Navigation")

menu = st.sidebar.radio(
    "Go to:",
    ["🏠 Home", "📰 Sources Analysis", "🔥 Trending Words"]
)

# =========================
# LOAD DATA
# =========================
objects = client.list_objects("silver-articles", recursive=True)

texts = []
sources = []

for obj in objects:
    try:
        data = client.get_object("silver-articles", obj.object_name).read()
        article = json.loads(data.decode("utf-8"))

        texts.append(article.get("content", ""))
        sources.append(article.get("source", ""))

    except:
        pass

# =========================
# HOME PAGE
# =========================
if menu == "🏠 Home":
    st.title("📊 News Analytics Dashboard")
    st.markdown("### Welcome to Big Data News Platform 🚀")

    col1, col2 = st.columns(2)

    col1.metric("📰 Total Articles", len(texts))
    col2.metric("🌐 Sources", len(set(sources)))

    st.info("Use the sidebar to explore analytics")

# =========================
# SOURCES ANALYSIS
# =========================
elif menu == "📰 Sources Analysis":
    st.title("📰 Articles by Source")

    source_count = Counter(sources)

    st.bar_chart(source_count)

    st.success("Analysis of news sources distribution")

# =========================
# TRENDING WORDS
# =========================
elif menu == "🔥 Trending Words":
    st.title("🔥 Top Trending Words")

    words = []
    for t in texts:
        words.extend(t.lower().split())

    word_count = Counter(words)

    top_words = word_count.most_common(10)

    st.write("### Top 10 Words")
    st.table(top_words)

    st.success("Most frequent words extracted from articles")