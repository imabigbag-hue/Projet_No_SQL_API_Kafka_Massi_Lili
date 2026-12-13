import os
import json
import hashlib
import psycopg2

from pathlib import Path
from dotenv import load_dotenv
from psycopg2.extras import Json
from validation import STATIONS, nettoyer


def main():
    load_dotenv()
    connexion = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    ajouts = doublons = rejets = fichiers_ignores = 0
    try:
        with connexion:
            with connexion.cursor() as curseur:
                curseur.execute(Path("init.sql").read_text(encoding="utf-8"))

        dossier = Path(os.getenv("RAW_DIR", "data/raw"))
        fichiers = sorted(dossier.glob("capteur_*.jsonl"))
        if not fichiers and os.getenv("BATCH_MODE") == "simulation":
            raise FileNotFoundError(f"Aucun fichier de simulation dans {dossier}")

        for fichier in fichiers:
            sensor_id = int(fichier.stem.split("_")[1])
            if sensor_id not in STATIONS:
                continue
            contenu = fichier.read_bytes()
            empreinte_fichier = hashlib.sha256(contenu).hexdigest()

            # Une transaction par fichier : les mesures, rejets et marqueurs
            # sont valides ensemble. En cas de panne, le fichier est rejoue.
            with connexion:
                with connexion.cursor() as curseur:
                    curseur.execute("""
                        INSERT INTO fichiers_batch (sensor_id, empreinte, nom_fichier)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (sensor_id, empreinte) DO NOTHING
                    """, (sensor_id, empreinte_fichier, fichier.name))
                    if curseur.rowcount == 0:
                        fichiers_ignores += 1
                        continue

                    print("Traitement :", fichier.name)
                    for ligne in contenu.splitlines():
                        texte = ligne.decode("utf-8", errors="replace")
                        try:
                            mesure = json.loads(ligne)
                            donnees = nettoyer(mesure, sensor_id)
                        except (ValueError, KeyError, TypeError, UnicodeError) as erreur:
                            empreinte = hashlib.sha256(
                                f"{sensor_id}:{texte.strip()}".encode("utf-8")
                            ).hexdigest()
                            curseur.execute("""
                                INSERT INTO rejets (sensor_id, contenu, raison, empreinte)
                                VALUES (%s, %s, %s, %s)
                                ON CONFLICT (empreinte) DO NOTHING
                            """, (sensor_id, Json({"ligne": texte.replace("\x00", "\\u0000")}), str(erreur), empreinte))
                            rejets += curseur.rowcount
                            continue

                        curseur.execute("""
                            INSERT INTO mesures
                            (sensor_id, station, horodatage, polluant, valeur, unite)
                            VALUES (%s, %s, %s, %s, %s, %s)
                            ON CONFLICT (sensor_id, horodatage) DO NOTHING
                        """, (sensor_id, STATIONS[sensor_id], *donnees))
                        if curseur.rowcount == 1:
                            ajouts += 1
                        else:
                            doublons += 1

                        curseur.execute("""
                            INSERT INTO suivi_batch (sensor_id, dernier_horodatage)
                            VALUES (%s, %s)
                            ON CONFLICT (sensor_id) DO UPDATE SET dernier_horodatage =
                                GREATEST(suivi_batch.dernier_horodatage, EXCLUDED.dernier_horodatage)
                        """, (sensor_id, donnees[0]))
    finally:
        connexion.close()

    print("\nChargement termine")
    print("Mesures ajoutees :", ajouts)
    print("Doublons ignores :", doublons)
    print("Nouveaux rejets :", rejets)
    print("Fichiers deja traites :", fichiers_ignores)


if __name__ == "__main__":
    main()
