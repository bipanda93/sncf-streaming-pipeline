# Databricks notebook source
import logging, os, sys

logging.basicConfig(level=logging.INFO, stream=sys.stdout, force=True,
                    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")

# Racine du bundle : ce notebook est déployé dans <racine>/databricks/notebooks/,
# le code Python (src/) dans <racine>/src/.
_chemin = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
if not _chemin.startswith("/Workspace"):
    _chemin = "/Workspace" + _chemin
_racine = os.path.dirname(os.path.dirname(os.path.dirname(_chemin)))
if not os.path.isdir(os.path.join(_racine, "src")):
    raise RuntimeError(f"Dossier src introuvable sous {_racine} : le bundle n'a pas été déployé en entier.")
sys.path.insert(0, _racine)

# COMMAND ----------

from src.historical.regularity_client import DATASETS
from src.historical.historical_silver_transform import run_historical_silver_transform
[run_historical_silver_transform(k) for k in DATASETS]
