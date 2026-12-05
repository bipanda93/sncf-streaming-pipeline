# Incidents 2026-12-05 — Exécution sur Azure Databricks et Silver incrémental

## 1. Driver du cluster injoignable, jobs continus relancés seuls

**Symptôme** : le 05/12 vers 07 h 43, le job `sncf-producteur` échoue après
9 h 44 d'exécution (démarré le 04/12 à 21 h 59) avec l'erreur
`Could not reach driver of cluster`. Le journal d'événements du cluster indique
un driver temporairement indisponible. Une alerte e-mail d'échec arrive.

**Diagnostic** : le job `sncf-bronze-streaming` redémarre à la même heure que le
producteur (07 h 43), sans intervention. Depuis, aucun redémarrage : le 06/12
à 00 h 16, les deux jobs sont en cours depuis plus de 16 heures.

**Cause racine** : non confirmée. Hypothèse : surcharge du driver sur le
nœud unique de 4 cœurs partagé par tous les jobs (producteur, Bronze,
Silver-Gold, historique). À vérifier : détail du journal d'événements du
cluster et métriques mémoire.

**Fix** : aucun nécessaire pour la reprise, les jobs continus redémarrent seuls.
Pistes : un cluster par job, garde-fou sur la taille des lots de Silver.

**Leçon retenue** : l'alerte d'échec et la reprise automatique des jobs continus
ont fonctionné comme prévu, ce qui est la preuve la plus utile de cet incident.
Les messages `Connection reset by peer` de py4j dans les logs d'une tâche ne
correspondaient pas à un redémarrage du cluster (vérifié sur la durée
d'exécution des jobs continus) : ils ne suffisent pas à conclure à un incident.

## 2. Import des modules depuis le dossier Git du workspace

**Symptôme** : `ImportError: cannot import name 'config' from 'src.streaming'
(unknown location)` dans un notebook.

**Cause racine** : le dépôt n'était pas dans le `sys.path` du notebook, et
`config` se trouve dans `src.ingestion`, pas dans `src.streaming`.

**Fix** : chaque notebook commence par une cellule qui ajoute le dossier Git du
workspace à `sys.path` et configure les logs ; l'import correct est
`from src.ingestion import config`.

**Leçon retenue** : vérifier le chemin réel d'un module avant de le citer.

## 3. Clé du compte de stockage absente dans un notebook

**Symptôme** : un notebook qui lit ADLS échoue avec une configuration
`fs.azure.account.key` invalide.

**Cause racine** : chaque notebook a sa propre session Spark. La clé du compte
de stockage n'est posée que par `build_spark_session` de Bronze (branche
Databricks, secret lu dans Key Vault). Les trois modules de `src/historical`
avaient leur propre constructeur de session, sans la clé.

**Fix** : ces trois modules délèguent désormais leur session au constructeur de
Bronze (`from src.streaming.bronze_ingestion import build_spark_session`), et
tout notebook qui touche ADLS passe par lui.

**Leçon retenue** : une configuration d'accès doit avoir un seul point
d'entrée, sinon chaque nouveau module doit la recopier.

## 4. Chemins Gold et Silver historiques introuvables

**Symptôme** : `PATH_NOT_FOUND` sur `gold/punctuality_trends`, puis sur
`silver/historical/ter`, quand `gold_disruption_context` tente de les lire.

**Cause racine** : la chaîne historique n'avait jamais été exécutée sur Azure,
alors que le contexte des perturbations lit `gold/punctuality_trends`.

**Fix** : job `sncf-historique` (hist_bronze, hist_silver, hist_gold), lancé une
fois : 22 240 lignes dans `gold/punctuality_trends`. `gold_context` est ensuite
ajouté comme troisième tâche de `sncf-silver-gold` (251 alertes, 249 avec région).

**Leçon retenue** : lister les tables dont dépend un traitement avant de le
déployer, et construire les dépendances d'abord.

## 5. Tâche créée sur le cluster par défaut au lieu du cluster partagé

**Symptôme** : une tâche créée dans l'interface propose par défaut un cluster
de job de 36 cœurs (Spark 4.1, Photon), très différent du cluster de 4 cœurs
(Databricks Runtime 15.4 LTS, Spark 3.5) sur lequel les autres jobs tournent.

**Cause racine** : le cluster par défaut du formulaire n'est pas celui du projet.

**Fix** : choisir le cluster existant pour chaque tâche. Une tâche créée par
erreur dans un job séparé est supprimée, puis ajoutée à `sncf-silver-gold` avec
une dépendance sur `gold`.

**Leçon retenue** : relire le cluster et la version de Spark de chaque tâche ;
décrire les jobs dans le dépôt (prochaine étape) évite ces choix manuels.

## 6. Conflit d'installation des bibliothèques

**Symptôme** : une exécution échoue avec `ERROR_DUPLICATE_INSTALLATION`
(installation de paquet en double).

**Cause racine** : les bibliothèques d'un job s'installent sur le cluster, qui
est partagé. Des versions épinglées différentes de celles déjà installées par
les autres jobs entrent en conflit.

**Fix** : déclarer les mêmes bibliothèques, sans épinglage, que les autres jobs ;
ne pas redémarrer le cluster partagé, qui porte les jobs continus.

**Leçon retenue** : sur un cluster partagé, les dépendances sont un état commun.
Un cluster par job, avec des versions épinglées, est le remède à décrire dans
le dépôt.

## 7. Durée des cycles Silver croissante

**Symptôme** : les cycles de `sncf-silver-gold` passent de 3 à 4 minutes, en hausse
régulière, puis à 7 min 09 avec la tâche `gold_context`, pour un seuil d'alerte à
8 minutes.

**Cause racine** : Silver relisait toute la table Bronze et réécrivait tout
Silver à chaque cycle, alors que Bronze grossit en continu (503 109 lignes le
05/12 à 01 h 21 UTC, 1 366 291 à 23 h 00 UTC).

**Fix** : Silver incrémental (lecture en flux de Bronze avec point d'avancement,
puis MERGE par perturbation ; voir `notes/decisions_architecture.md`,
2026-12-06). Premier passage : 4 min 19 pour 1 366 291 lignes en 5 lots ;
premier cycle normal : 1 min 16 pour le job entier.

**Leçon retenue** : un choix documenté (« relire tout Bronze pour dédoublonner »)
doit être remesuré quand le volume change ; le gain se démontre en mesurant la
durée avant et après.

## 8. Tests locaux : session Spark sans Delta, script ramassé par pytest

**Symptôme** : les cinq tests du MERGE échouent avec
`TypeError: 'JavaPackage' object is not callable` ; un `pytest` lancé sans
dossier ramasse `scripts/test_keyvault.py`, qui appelle Key Vault dès l'import et
échoue sans identifiants Azure.

**Cause racine** : la fixture `spark` de `tests/conftest.py` créait une session
sans les JAR Delta (les tests existants ne manipulaient que des DataFrames en
mémoire). Et `pytest.ini` ne fixait pas `testpaths`.

**Fix** : la fixture passe par `configure_spark_with_delta_pip` quand `delta` est
installé ; `testpaths = tests` dans `pytest.ini`.

**Leçon retenue** : un test qui écrit du Delta exige une session configurée pour
Delta ; limiter la collecte aux vrais tests.
