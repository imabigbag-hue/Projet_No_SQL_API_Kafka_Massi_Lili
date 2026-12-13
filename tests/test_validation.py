import copy
import json
import unittest
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from validation import nettoyer


class TestValidation(unittest.TestCase):
    def setUp(self):
        self.mesure = {
            "value": 0.012,
            "parameter": {"name": "pm10", "units": "mg/m3"},
            "period": {"datetimeTo": {"utc": "2026-10-23T09:00:00+02:00"}},
        }

    def test_conversion_et_utc(self):
        date, polluant, valeur, unite = nettoyer(self.mesure, 7941)
        self.assertEqual(date, datetime(2026, 10, 23, 7, tzinfo=timezone.utc))
        self.assertEqual((polluant, valeur, unite), ("pm10", 12.0, "µg/m³"))

    def test_zero_valide(self):
        self.mesure["value"] = 0
        self.assertEqual(nettoyer(self.mesure, 7941)[2], 0)

    def test_valeurs_invalides(self):
        for valeur in (None, True, -50, float("nan"), float("inf"), "NA", 1e308):
            with self.subTest(valeur=valeur), self.assertRaises(ValueError):
                mesure = copy.deepcopy(self.mesure)
                mesure["value"] = valeur
                nettoyer(mesure, 7941)

    def test_champs_invalides(self):
        for champ, valeur in (("parameter", None), ("period", {}), ("period", None)):
            with self.subTest(champ=champ), self.assertRaises(ValueError):
                mesure = copy.deepcopy(self.mesure)
                mesure[champ] = valeur
                nettoyer(mesure, 7941)
        for date in ("2026-10-23T07:00:00", "2099-01-01T00:00:00Z", None):
            with self.subTest(date=date), self.assertRaises(ValueError):
                mesure = copy.deepcopy(self.mesure)
                mesure["period"]["datetimeTo"]["utc"] = date
                nettoyer(mesure, 7941)
        with self.assertRaises(ValueError):
            nettoyer(self.mesure, 7944)

    def test_historique_reel(self):
        dossier = Path(__file__).resolve().parents[1] / "data/simulation"
        compte = Counter()
        dates = {}
        cles = set()
        for fichier in sorted(dossier.glob("capteur_*.jsonl")):
            sensor_id = int(fichier.stem.split("_")[1])
            with fichier.open(encoding="utf-8") as source:
                for ligne in source:
                    date, _, _, _ = nettoyer(json.loads(ligne), sensor_id)
                    cle = (sensor_id, date)
                    self.assertNotIn(cle, cles)
                    cles.add(cle)
                    compte[sensor_id] += 1
                    dates.setdefault(sensor_id, []).append(date)
        self.assertEqual(dict(compte), {7941: 697, 7944: 697, 13931342: 700, 13931336: 700})
        self.assertEqual(len(cles), 2794)
        for horodatages in dates.values():
            self.assertGreaterEqual(max(horodatages)-min(horodatages), timedelta(days=30))


if __name__ == "__main__":
    unittest.main()
