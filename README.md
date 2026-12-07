# Pipeline de Streaming Temps Réel SNCF

[![CI](https://github.com/bipanda93/sncf-streaming-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/bipanda93/sncf-streaming-pipeline/actions/workflows/ci.yml)

**Documentation en ligne** : https://bipanda93.github.io/sncf-streaming-pipeline/ (architecture, décisions, incidents, CI/CD, journal de projet)

Architecture data engineering cloud-native pour l'ingestion, le traitement et la restitution des perturbations ferroviaires SNCF en temps réel, avec historique de régularité et détection d'anomalies.

**Auteur** : Bipanda Franck Ulrich — Mastère Data Engineering, Digital School de Paris

---

## Vue d'ensemble

Ce projet ingère en continu les données de perturbations du réseau SNCF (API Navitia), les traite via une architecture medallion (Bronze/Silver/Gold), et les restitue dans un dashboard Power BI interactif à 4 pages et dans un tableau de bord Streamlit (santé des données, carte des gares touchées, résumés générés par Claude). Il combine streaming temps réel (Kafka) et historique batch (données de régularité 2013-2026) dans une même architecture.

## Chiffres clés

- 564 035 messages distincts ingérés en continu (Bronze, relevé du 23/11/2026)
- 17 778 perturbations distinctes après dédoublonnage (Silver, relevé du 09/09/2026)
- 21 814 lignes d'historique de régularité (2013-2026)
- 6 DAGs Airflow, validés sur Docker Compose puis sur Kubernetes (AKS, retiré depuis) ; sur Azure, leur rôle est tenu par 4 jobs Databricks
- 11 fichiers Terraform (7 thématiques et 4 de socle), 34 ressources : déploiement réel sur Azure le 10/09/2026, destruction de 37 ressources le 14/09/2026 pour limiter les coûts, puis nouveau déploiement en décembre 2026 pour l'exécution sur Databricks
- 8 contrôles CI obligatoires sur `main`, 90 tests automatisés
- Exécution autonome sur Azure Databricks depuis le 05/12/2026 : 4 jobs (2 en continu, 1 toutes les 10 minutes, 1 à la demande), sans poste local ; infrastructure de nouveau déployée (34 ressources depuis le retrait d'AKS, le 06/12/2026)
- Déploiement à la demande depuis GitHub Actions (06/12/2026) : state Terraform distant, authentification OIDC sans secret client, cluster et jobs Databricks décrits dans le dépôt
- 1 366 291 lignes Bronze lues par Silver au premier passage incrémental (relevé du 05/12/2026), 22 240 lignes d'historique de ponctualité sur Azure
- Cycle Silver-Gold ramené de 7 min 09 (Silver complet) à 1 min 16 (Silver incrémental), voir [Exploitation](https://bipanda93.github.io/sncf-streaming-pipeline/exploitation/)

## Architecture

### Vue d'ensemble : local et Azure

![Architecture du pipeline sur deux voies : local (Docker, Airflow) et Azure (Databricks, Terraform, GitHub Actions)](docs/assets/architecture_deux_voies.png)

Le même code (`src/`) s'exécute dans deux environnements, et seule la configuration change (variables d'environnement). En local, Docker et Airflow (6 DAGs) orchestrent Kafka et des tables Delta sur disque. Sur Azure, des jobs Databricks sur un cluster partagé lisent Event Hubs et écrivent des tables Delta sur ADLS Gen2 ; l'infrastructure est créée par Terraform et le pipeline déployé par un Asset Bundle, depuis des workflows GitHub Actions authentifiés par OIDC. Les traitements périphériques (métriques, Isolation Forest, enrichissement par Claude, purge RGPD) ne sont pas encore portés sur Databricks.

Schémas détaillés : [version locale](docs/assets/architecture_locale.png) (Airflow et ses 6 DAGs) et [déploiement Azure](docs/assets/architecture_azure.png) (infrastructure, Databricks et CI/CD).

### Flux logique

```mermaid
flowchart LR
  AF{{"Airflow<br/>6 DAGs"}}
  subgraph PIPE["Pipeline SNCF"]
    direction LR
    API["API SNCF<br/>temps réel"] --> PROD["Producteur<br/>Python"] --> KAF["Kafka<br/>Event Hubs sur Azure"]
    OD["Open data SNCF<br/>régularité"]
    REF["Référentiel<br/>gares"]
    BR[("Bronze<br/>Delta")]
    SI[("Silver<br/>Delta")]
    GO[("Gold<br/>Delta")]
    KAF --> BR
    OD --> BR
    BR --> SI
    REF --> SI
    SI --> GO
    GO --> IF["Isolation Forest<br/>anomalies"]
    GO --> CL["Claude API<br/>résumés"]
    GO --> PB["Power BI"]
    GO --> ST["Streamlit<br/>santé, carte, ML"]
    IF --> ST
    CL --> ST
  end
  AF -.orchestre.-> PIPE
  AF -.échec.-> SL["Slack<br/>alertes"]
```

Les données arrivent de l'API SNCF (temps réel) et de l'open data (historique), passent par Kafka puis par les trois couches Delta Bronze, Silver et Gold. Le Gold alimente Power BI, Streamlit, l'Isolation Forest et les résumés Claude. Airflow orchestre l'ensemble et prévient Slack en cas d'échec ; sur Azure, ce rôle est tenu par des Databricks Jobs (voir « Exécution sur Azure Databricks »). Le détail des outils est sur la page [Outils et flux](https://bipanda93.github.io/sncf-streaming-pipeline/outils/).

Architecture medallion complète, avec une table de pont (bridge table) pour gérer les relations multi-valeurs (une perturbation touche souvent plusieurs régions et gares à la fois). Diagramme détaillé : docs/schema_donnees.md

## Stack technique

| Couche | Outils |
|---|---|
| Ingestion | Kafka, Python |
| Traitement | PySpark, Delta Lake |
| Orchestration | Apache Airflow (6 DAGs), Docker Compose en local, AKS via Helm (KubernetesExecutor) validé puis détruit ; Databricks Jobs sur Azure (déployés le 05/12/2026) |
| Infrastructure | Terraform, Azure (Event Hubs, Databricks, ADLS Gen2, Key Vault), state distant ; AKS et Container Registry déployés en septembre puis retirés ; déployée le 10/09/2026, détruite le 14/09, de nouveau déployée en décembre 2026 pour l'exécution sur Databricks |
| Monitoring | Alertes e-mail Databricks (échec, retard de traitement, durée anormale), Azure Managed Grafana (retrait prévu) ; Prometheus + Grafana sur AKS validés puis retirés avec le cluster |
| Restitution | Power BI (architecture double : Fabric Direct Lake + Desktop Import), tableau de bord Streamlit (carte pydeck) |
| IA | Isolation Forest (détection d'anomalies), Claude API (enrichissement) |
| Documentation | MkDocs Material, publiée sur GitHub Pages à chaque fusion dans `main` |
| CI/CD | GitHub Actions (8 contrôles : lint, tests unitaires, tests des DAGs, scan de secrets, validation Terraform et Compose, build Docker, build du site de documentation), Dependabot, contrôles obligatoires sur main |

## Intégration continue

Chaque pull request vers `main` lance huit contrôles (`.github/workflows/ci.yml`), tous obligatoires pour fusionner (ruleset sur `main`, sans contournement possible) :

- **dag-tests** : les 6 DAGs Airflow se chargent sans erreur, un DAG par fichier, identifiants uniques (Airflow 3.3.2, comme l'image de production) ;
- **unit-tests** : tests unitaires du client SNCF (mode mock, erreurs HTTP, pagination) et du producteur Kafka (enveloppe, clé, flush), sans réseau ni broker ;
- **lint** : analyse statique du code Python avec ruff ;
- **secret-scan** : recherche de secrets dans les commits avec Gitleaks ;
- **terraform-validate** : formatage et validation de la configuration Terraform, sans connexion à Azure ;
- **compose-validate** : validation de `docker-compose.yml` ;
- **docker-build** : construction de l'image Airflow et vérification de Java 17, PySpark, Delta et Airflow à l'intérieur ;
- **docs-build** : construction stricte du site de documentation (MkDocs), publié sur GitHub Pages après chaque fusion.

Dependabot propose chaque semaine les mises à jour des dépendances Python, des actions GitHub, de l'image Docker et de Terraform.

Aucun contrôle ne dépend d'Azure, de Kafka ou de l'API SNCF, et aucun secret n'est à configurer : la CI tourne sur GitHub seul.

Le déploiement se fait par deux workflows manuels, protégés par l'environnement GitHub `azure-deploy` (approbation obligatoire) et authentifiés auprès d'Azure par OIDC, sans secret client : `deploy.yml` (Terraform : `plan`, `apply`, `destroy`, avec un state distant) et `deploy-pipeline.yml` (Databricks : `validate` ou `deploy`). Le mode `deploy` reste à valider de bout en bout sur un workspace neuf (voir `notes/decisions_architecture.md`, 2026-12-06).

## Orchestration Airflow

6 DAGs, validés sur Docker Compose en local et sur Kubernetes (AKS) avant la destruction de l'infra :
- ingestion_bronze_temps_reel : ingestion Kafka vers Bronze, horaire
- silver_gold_temps_reel : Silver vers Gold vers export Power BI, toutes les 4h
- historique_mensuel : chargement de l'historique de régularité
- enrichissement_llm_mensuel : enrichissement via Claude API
- gouvernance_rgpd : politique de rétention et traçabilité
- pipeline_complet_manuel : exécution manuelle de bout en bout

## Exécution sur Azure Databricks

Depuis le 05/12/2026, le pipeline s'exécute sur Azure Databricks sans poste local, avec les mêmes modules Python (`src/`), lus depuis un dossier Git du workspace par des notebooks fins. Un seul nœud de 4 cœurs (Databricks Runtime 15.4 LTS) porte les quatre jobs :

| Job | Mode | Rôle |
|---|---|---|
| `sncf-producteur` | continu | API SNCF vers Event Hubs |
| `sncf-bronze-streaming` | continu | Event Hubs vers Bronze (Delta sur ADLS Gen2) |
| `sncf-silver-gold` | toutes les 10 minutes | Silver (incrémental), Gold temps réel, contexte des perturbations : trois tâches chaînées, une relance après 1 minute |
| `sncf-historique` | à la demande | historique de régularité : Bronze, Silver, Gold (ponctualité) |

Alertes par e-mail en cas d'échec, seuil de retard de streaming sur Bronze (50 000 enregistrements) et seuil de durée à 8 minutes sur Silver-Gold. Silver est incrémental : lecture en flux de Bronze avec point d'avancement, puis MERGE par perturbation ; le cycle Silver-Gold est passé de 7 min 09 à 1 min 16 (voir la page [Exploitation](https://bipanda93.github.io/sncf-streaming-pipeline/exploitation/)).

L'incident du 05/12 (driver du cluster injoignable, jobs continus relancés seuls) est décrit dans `notes/incidents_2026-12-05.md`. Les jobs en service ont été créés à la main ; ils sont désormais décrits dans le dépôt (Asset Bundle, dossier `databricks/`) et redéployables par le workflow « Déployer le pipeline Databricks », dont le mode `deploy` reste à valider sur un workspace neuf.

## Dashboard Power BI

4 pages, style visuel aligné sur le site de documentation (fond de nuit, panneaux sombres, accent doré), rapport en cours de finalisation :
1. Vue d'ensemble : KPI temps réel (perturbations actives, durée moyenne, régions touchées, moyenne journalière)
2. Régions et gares : carte et tableau de détail par région (perturbations, gares touchées, moyennes par jour)
3. Types de perturbations : matrice région x effet avec priorité moyenne, répartition par niveau d'alerte
4. Ponctualité : KPI par type de transport, ponctualité par année, écart des régions TER à la moyenne, taux d'annulation

Détail du modèle, des mesures et des pièges : page [Rapport Power BI](https://bipanda93.github.io/sncf-streaming-pipeline/rapport_powerbi/).

Modélisation DAX avancée, notamment le pattern TREATAS pour filtrer entre tables sans relation physique directe (nécessaire car une perturbation peut toucher plusieurs régions/gares simultanément).

## Tableau de bord Streamlit

Trois onglets, avec un thème visuel aligné sur le site de documentation :
1. Santé des données : fraîcheur, volume et qualité de chaque table Delta (Bronze, Silver, Gold).
2. Carte : gares touchées par les perturbations actives, colorées par niveau d'alerte, avec infobulle. Les arrêts sont localisés par jointure sur le code UIC avec le référentiel SNCF « gares voyageurs » (`reference/gares_voyageurs.csv`, 2950 gares) : entre 87 % et 92 % des arrêts sont retrouvés selon les perturbations actives au moment du lancement (valeur affichée dans l'onglet), les cars et les gares étrangères n'y figurent pas.
3. ML et LLM : résumés mensuels générés par l'API Claude ; résultats de la détection d'anomalies (z-score, puis Isolation Forest dès 50 points d'historique, actif aujourd'hui).

Il montre les données du dernier lancement du pipeline, pas un service permanent.

## Défis techniques résolus

- Corruption de checkpoint Kafka après arrêt brutal, diagnostiquée et résolue
- Perte silencieuse de données via /tmp non persistant, corrigée
- Conflits de transaction Delta Lake liés à la concurrence des DAGs
- Audit qualité de données : détection d'un mélange de 3 granularités géographiques dans l'historique de ponctualité, quantification d'un risque de double comptage (~18% sur l'échantillon testé), corrigé par filtrage explicite
- Incident de sécurité : exposition accidentelle d'un secret Azure dans un commit, révoqué immédiatement et documenté
- Migration Kafka vers Azure Event Hubs : clé d'authentification en écriture confondue avec la clé en lecture seule (erreur TOPIC_AUTHORIZATION_FAILED), diagnostiquée et corrigée en séparant les deux usages dans la configuration
- CI/CD Terraform : deux outils locaux conteneurisés (Azure CLI et Terraform) reposant sur des mécanismes de credentials distincts, source d'une confusion de diagnostic résolue en clarifiant l'architecture d'outillage locale
- Déploiement Airflow sur Kubernetes (AKS) : identités managées mal ciblées (identité du plan de contrôle du cluster au lieu de celle des nœuds), accès Key Vault corrigé en conséquence ; volumes de logs persistants bloqués par une classe de stockage incompatible (ReadWriteMany), résolu en ciblant explicitement la classe adaptée
- Environnement : pandas 3 et PySpark 4.1 incompatibles sur la conversion des timestamps (`toPandas()`), pandas épinglé sous la version 3 et colonnes timestamp converties en texte
- Secret expiré : clé API Claude refusée (erreur 401) sans alerte préalable, et conteneur Airflow qui gardait l'ancienne version des dépendances après fusion d'une mise à jour : reconstruction de l'image et vérification des versions dans le conteneur
- Monitoring Kubernetes : crashs de pod diagnostiqués à tort comme un problème mémoire, cause réelle identifiée via l'historique des événements Kubernetes (contrôles de santé trop stricts pour un nœud sous contention CPU)
- Silver qui relisait tout Bronze à chaque cycle : durée croissante (3 à 4 minutes, puis 7 min 09 avec le contexte des perturbations), remplacée par une lecture en flux avec MERGE par perturbation : 1 min 16 par cycle, rattrapage initial de 1,37 million de lignes en 4 min 19
- Jobs continus sur Databricks : driver du cluster injoignable après 9 h 44, alerte reçue et reprise automatique, cause non confirmée (hypothèse : nœud unique partagé)
- Sessions Spark par notebook sur Databricks : la clé du compte de stockage n'était posée que par le constructeur de session de Bronze ; les modules historiques lui délèguent désormais leur session

Détail complet de chaque incident : dossier notes/

## Décisions d'architecture documentées

Chaque choix structurant est justifié et tracé dans notes/decisions_architecture.md, notamment le choix d'une architecture double Power BI, l'usage de tables de pont plutôt qu'un schéma en étoile classique, le choix de TREATAS plutôt qu'une relation bidirectionnelle en DAX, les choix d'architecture Kubernetes (exécuteur, distribution des DAGs, gestion des identités Azure), puis, en décembre 2026, l'exécution sur Databricks Jobs et le Silver incrémental. Le déploiement continu a d'abord été la limite assumée du sujet, pour une raison de coût ; deux voies sont comparées dans la page « Deux voies de déploiement » du site de documentation. La voie A (Azure complet) a été retenue et réalisée pour l'exécution : le pipeline tourne sur Azure Databricks. La voie B (serveur privé) reste l'alternative. Depuis le 06/12/2026, un déploiement à la demande existe (state Terraform distant, OIDC, Asset Bundle) ; son exécution complète sur un workspace neuf reste à valider.

## Limites connues

- Databricks : un seul nœud de 4 cœurs partagé par les quatre jobs ; un incident de driver injoignable le 05/12/2026 (cause non confirmée) ; bibliothèques des jobs non épinglées (conflit d'installation sur le cluster partagé), à corriger par un cluster par job
- Le producteur republie toutes les perturbations à chaque cycle : environ 98 % de doublons dans Bronze, absorbés par Silver
- Contexte des perturbations : 2 alertes sur 251 sans région (relevé du 05/12/2026)
- Monitoring Azure Managed Grafana (natif Azure) : accessible mais sans métriques AKS en direct, lien complet non implémenté — supplanté par un monitoring local (Prometheus + Grafana sur AKS), pleinement fonctionnel
- Isolation Forest : actif (le seuil de 50 points d'historique est dépassé), réajusté à chaque exécution ; sa précision n'est pas mesurée, faute d'anomalies étiquetées
- Déploiement à la demande, pas à chaque fusion : le mode `deploy` du workflow Databricks (secrets, bundle, vérification des jobs) n'a pas encore été exécuté de bout en bout ; il se teste sur un workspace neuf, après un `destroy` puis un `apply`
- La CI ne vérifie pas l'exécution de Spark, de Delta ni de l'API Claude : les montées de version de ces dépendances se testent en local
- Certains sous-réseaux TER historiques nécessitent encore une correspondance fine vers les régions actuelles

## Lancer le projet

1. Copier `.env.example` vers `.env` et le remplir (token SNCF, Kafka, clé `ANTHROPIC_API_KEY` pour l'enrichissement ; sans clé, les clients passent en mode simulé).
2. Démarrer Kafka, Kafka UI et Airflow : `docker compose up -d` (Airflow sur http://localhost:8081).
3. Tableau de bord : installer `requirements.txt` dans un environnement Python 3.12 avec Java 17, puis `streamlit run src/dashboard_streamlit.py`.
4. Tests : `python -m pytest tests --ignore=tests/test_dags.py` (les tests des DAGs exigent Airflow et tournent en CI).
5. Documentation : `pip install -r requirements-docs.txt` puis `mkdocs serve`.

Après une mise à jour des dépendances, reconstruire l'image Airflow (`docker compose build airflow`).
