
import json
import os
from datetime import datetime, time, timedelta, timezone

import pandas as pd
import psycopg2
import redis
import streamlit as st
from dotenv import load_dotenv


# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

load_dotenv()

st.set_page_config(
    page_title="OpenAQ - Qualité de l'air",
    page_icon="🌍",
    layout="wide"
)

# --------------------------------------------------
# 2. Connexion à PostgreSQL
# --------------------------------------------------

def connexion_postgres():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "openaq"),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", "")
    )


# --------------------------------------------------
# 3. Connexion à Redis
# --------------------------------------------------

def connexion_redis():
    client = redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", "6379")),
        decode_responses=True
    )
    client.ping()
    return client


# --------------------------------------------------
# 4. Récupération de l'historique PostgreSQL
# --------------------------------------------------

def recuperer_historique(date_debut, date_fin, station, polluant):
    connexion = connexion_postgres()

    try:
        requete = """
            SELECT
                sensor_id,
                station,
                horodatage,
                polluant,
                valeur,
                unite
            FROM mesures
            WHERE horodatage >= %s
              AND horodatage < %s
        """

        parametres = [
            datetime.combine(date_debut, time.min, tzinfo=timezone.utc),
            datetime.combine(date_fin + timedelta(days=1), time.min, tzinfo=timezone.utc)
        ]

        if station != "Toutes":
            requete += " AND station = %s"
            parametres.append(station)

        if polluant != "Tous":
            requete += " AND polluant = %s"
            parametres.append(polluant)

        requete += " ORDER BY horodatage DESC"

        with connexion.cursor() as curseur:
            curseur.execute(requete, parametres)
            lignes = curseur.fetchall()
            colonnes = [description[0] for description in curseur.description]

        return pd.DataFrame(lignes, columns=colonnes)

    finally:
        connexion.close()


def bornes_historique():
    connexion = connexion_postgres()
    try:
        with connexion.cursor() as curseur:
            curseur.execute("SELECT MIN(horodatage), MAX(horodatage) FROM mesures")
            debut, fin = curseur.fetchone()
        if debut is not None and fin is not None:
            return debut.astimezone(timezone.utc).date(), fin.astimezone(timezone.utc).date()
        return None
    finally:
        connexion.close()


# --------------------------------------------------
# 5. Récupération des dernières mesures dans Redis
# --------------------------------------------------

def recuperer_temps_reel():
    client = connexion_redis()
    mesures = []

    for cle in client.scan_iter(match="openaq:dernier:capteur:*"):
        contenu = client.get(cle)

        if contenu is None:
            continue

        try:
            mesure = json.loads(contenu)
            mesures.append(mesure)
        except (json.JSONDecodeError, TypeError):
            continue

    return pd.DataFrame(mesures)


# --------------------------------------------------
# 6. Interface du tableau de bord
# --------------------------------------------------

st.title("🌍 OpenAQ - Surveillance de la qualité de l'air")
st.caption("Projet Master Jumeaux Numériques — Batch et Streaming")

onglet_historique, onglet_temps_reel = st.tabs(
    ["📊 Historique PostgreSQL", "⚡ Temps réel Redis"]
)


# --------------------------------------------------
# 7. Vue historique
# --------------------------------------------------

with onglet_historique:
    st.header("Historique des mesures")

    try:
        bornes = bornes_historique()
    except psycopg2.Error:
        bornes = None
    if bornes:
        debut_disponible, fin_disponible = bornes
        debut_defaut = max(debut_disponible, fin_disponible - timedelta(days=31))
        fin_defaut = fin_disponible
        st.caption(f"Donnees disponibles du {debut_disponible} au {fin_disponible} (UTC)")
    else:
        fin_defaut = datetime.now(timezone.utc).date()
        debut_defaut = fin_defaut - timedelta(days=30)

    colonne1, colonne2 = st.columns(2)
    with colonne1:
        date_debut = st.date_input("Date de debut (UTC)", value=debut_defaut)
    with colonne2:
        date_fin = st.date_input("Date de fin (UTC)", value=fin_defaut)

    station_selection = st.selectbox("Station", ["Toutes", "Roubaix", "Wattignies"])

    polluant_selection = st.selectbox(
        "Polluant",
        ["Tous", "pm10", "pm25"]
    )

    if date_debut > date_fin:
        st.warning("La date de début doit précéder la date de fin.")
    else:
        try:
            df = recuperer_historique(
                date_debut,
                date_fin,
                station_selection,
                polluant_selection
            )

            if df.empty:
                st.info("Aucune mesure trouvée pour ces filtres.")
            else:
                st.metric("Nombre de mesures", len(df))
                for polluant, groupe in df.groupby("polluant"):
                    col1, col2 = st.columns(2)
                    col1.metric(f"{polluant} - moyenne", f"{groupe['valeur'].mean():.2f} µg/m³")
                    col2.metric(f"{polluant} - maximum", f"{groupe['valeur'].max():.2f} µg/m³")

                st.subheader("Évolution des mesures")
                graphique = df.copy()
                graphique["horodatage"] = pd.to_datetime(graphique["horodatage"], utc=True)
                graphique["capteur"] = graphique["station"] + " - " + graphique["polluant"]
                graphique = graphique.sort_values("horodatage")
                st.line_chart(graphique, x="horodatage", y="valeur", color="capteur")

                st.subheader("Données détaillées")
                st.dataframe(
                    df,
                    use_container_width=True,
                    hide_index=True
                )

        except Exception as erreur:
            st.error(f"Erreur PostgreSQL : {erreur}")


# --------------------------------------------------
# 8. Vue temps réel
# --------------------------------------------------

with onglet_temps_reel:
    st.header("Dernières mesures reçues")
    st.caption("Les horodatages correspondent aux mesures sources, pas à l’heure du rejeu. En simulation, les données sont historiques.")

    if st.button("🔄 Actualiser les données Redis"):
        st.rerun()

    try:
        df_redis = recuperer_temps_reel()

        if df_redis.empty:
            st.info(
                "Aucune mesure disponible dans Redis. "
                "Vérifie que le producteur et le consommateur Streaming fonctionnent."
            )
        else:
            st.metric(
                "Capteurs avec une dernière mesure",
                len(df_redis)
            )

            colonnes_utiles = [
                colonne
                for colonne in [
                    "sensor_id",
                    "station",
                    "horodatage",
                    "polluant",
                    "valeur",
                    "unite"
                ]
                if colonne in df_redis.columns
            ]

            st.subheader("Dernière mesure par capteur")

            st.dataframe(
                df_redis[colonnes_utiles],
                use_container_width=True,
                hide_index=True
            )

    except Exception as erreur:
        st.error(f"Erreur Redis : {erreur}")


# --------------------------------------------------
# 9. Pied de page
# --------------------------------------------------

st.divider()
st.caption(
    "Sources : OpenAQ | Stockage historique : PostgreSQL | "
    "Indicateurs temps réel : Redis"
)
