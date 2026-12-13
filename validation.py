"""Regles communes au batch et au consommateur Kafka."""
import math
from datetime import datetime, timezone

STATIONS = {
    7941: "Roubaix", 7944: "Roubaix",
    13931342: "Wattignies", 13931336: "Wattignies",
}
POLLUANTS = {7941: "pm10", 7944: "pm25", 13931342: "pm10", 13931336: "pm25"}


def nettoyer(mesure, sensor_id=None):
    if not isinstance(mesure, dict):
        raise ValueError("La mesure doit etre un objet JSON")
    valeur = mesure.get("value")
    if valeur is None or isinstance(valeur, bool):
        raise ValueError("Valeur manquante ou invalide")
    try:
        valeur = float(valeur)
    except (ValueError, TypeError, OverflowError) as erreur:
        raise ValueError("Valeur non numerique") from erreur
    if not math.isfinite(valeur) or valeur < 0:
        raise ValueError("Valeur invalide")

    parametre = mesure.get("parameter")
    if not isinstance(parametre, dict):
        raise ValueError("Parametre manquant")
    polluant = parametre.get("name")
    if polluant not in ("pm10", "pm25"):
        raise ValueError("Polluant non reconnu")
    if sensor_id is not None and POLLUANTS.get(sensor_id) != polluant:
        raise ValueError("Polluant incompatible avec le capteur")
    unite = parametre.get("units")
    if not isinstance(unite, str):
        raise ValueError("Unite manquante")
    unite = unite.strip().replace("μ", "µ").replace("³", "3").replace("Â", "")
    if unite == "mg/m3":
        valeur *= 1000
    elif unite not in ("µg/m3", "ug/m3"):
        raise ValueError("Unite invalide")
    if not math.isfinite(valeur):
        raise ValueError("Valeur invalide apres conversion")

    try:
        date = mesure["period"]["datetimeTo"]["utc"]
        horodatage = datetime.fromisoformat(date.replace("Z", "+00:00"))
    except (KeyError, TypeError, ValueError, AttributeError) as erreur:
        raise ValueError("Horodatage invalide ou manquant") from erreur
    if horodatage.tzinfo is None:
        raise ValueError("Fuseau horaire manquant")
    horodatage = horodatage.astimezone(timezone.utc)
    if horodatage > datetime.now(timezone.utc):
        raise ValueError("Date dans le futur")
    return horodatage, polluant, valeur, "µg/m³"
