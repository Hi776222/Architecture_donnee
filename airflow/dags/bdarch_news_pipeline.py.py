# dags/bdarch_news_pipeline.py

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import requests
import json
import logging

# ── Configuration ──────────────────────────────────────────
default_args = {
    "owner": "iadata_student",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

# ── DAG définition ─────────────────────────────────────────
with DAG(
    dag_id="bdarch_news_pipeline",          # nom affiché dans Airflow
    description="Pipeline de collecte et traitement des actualités",
    schedule_interval="@hourly",             # @hourly = chaque heure
    start_date=datetime(2026, 1, 1),
    catchup=False,                           # ne pas rattraper les runs passés
    tags=["bigdata", "news"],                # tags affichés dans l'UI
    default_args=default_args,
) as dag:

    # ── TASK 1 : Démarrage ─────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ── TASK 2 : Extraction des news via API ───────────────
    def extract_news(**context):
        """Récupère les articles depuis une API news"""
        logging.info("Extraction des news en cours...")

        # Exemple avec NewsAPI (remplace par ta clé)
        # url = "https://newsapi.org/v2/top-headlines"
        # params = {"country": "fr", "apiKey": "TON_API_KEY", "pageSize": 50}
        # response = requests.get(url, params=params)
        # articles = response.json()["articles"]

        # Données simulées pour le test
        articles = [
            {"title": f"Article {i}", "content": f"Contenu {i}", "source": "NewsAPI"}
            for i in range(10)
        ]

        # Passe les données à la tâche suivante via XCom
        context["ti"].xcom_push(key="raw_articles", value=articles)
        logging.info(f"{len(articles)} articles extraits")
        return len(articles)

    extract = PythonOperator(
        task_id="extract_news",
        python_callable=extract_news,
    )

    # ── TASK 3 : Transformation / nettoyage ───────────────
    def transform_news(**context):
        """Nettoie et structure les articles"""
        articles = context["ti"].xcom_pull(
            key="raw_articles", task_ids="extract_news"
        )
        logging.info(f"Transformation de {len(articles)} articles...")

        cleaned = []
        for article in articles:
            cleaned.append({
                "title": article["title"].strip(),
                "content": article["content"].strip(),
                "source": article["source"],
                "processed_at": datetime.utcnow().isoformat(),
            })

        context["ti"].xcom_push(key="clean_articles", value=cleaned)
        logging.info("Transformation terminée")
        return len(cleaned)

    transform = PythonOperator(
        task_id="transform_news",
        python_callable=transform_news,
    )

    # ── TASK 4 : Chargement (stockage) ────────────────────
    def load_news(**context):
        """Sauvegarde les articles transformés"""
        articles = context["ti"].xcom_pull(
            key="clean_articles", task_ids="transform_news"
        )
        logging.info(f"Chargement de {len(articles)} articles...")

        # Ici tu peux écrire vers PostgreSQL, S3, Elasticsearch, etc.
        # Exemple JSON local pour le test :
        output_path = f"/tmp/news_{datetime.utcnow().strftime('%Y%m%d_%H')}.json"
        with open(output_path, "w") as f:
            json.dump(articles, f, ensure_ascii=False, indent=2)

        logging.info(f"Articles sauvegardés dans {output_path}")
        return output_path

    load = PythonOperator(
        task_id="load_news",
        python_callable=load_news,
    )

    # ── TASK 5 : Fin ───────────────────────────────────────
    end = EmptyOperator(task_id="end")

    # ── Ordre d'exécution (pipeline) ──────────────────────
    start >> extract >> transform >> load >> end