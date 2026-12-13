import os
import subprocess
import sys

from dotenv import load_dotenv

load_dotenv()

mode = os.getenv("BATCH_MODE", "simulation")
if mode not in ("simulation", "live"):
    raise ValueError("BATCH_MODE doit etre simulation ou live")

if mode == "simulation":

    print("Mode simulation", flush=True)

    os.environ["RAW_DIR"] = "data/simulation"
    os.environ["BATCH_MODE"] = "simulation"

else:

    print("Extraction des donnees", flush=True)

    os.environ["RAW_DIR"] = "data/raw"

    subprocess.run(
        [sys.executable, "historique.py"],
        check=True
    )

print("Chargement des donnees", flush=True)

subprocess.run(
    [sys.executable, "chargement.py"],
    check=True
)

print("Traitement par lots termine")