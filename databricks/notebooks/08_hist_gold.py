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

# Contrôle d'accès au stockage avant le calcul (la session Spark de Bronze pose la clé du compte).
from src.streaming import bronze_ingestion
bronze_ingestion.build_spark_session(app_name="check")
print({c: [f.name for f in dbutils.fs.ls("abfss://%s@stsncfdev.dfs.core.windows.net/" % c)] for c in ["bronze", "silver", "gold"]})

# COMMAND ----------

from src.historical import gold_punctuality_trends
gold_punctuality_trends.run_gold_punctuality_trends()
