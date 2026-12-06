# Journal des décisions d'architecture — Projet SNCF Streaming Pipeline

Ce document répertorie les choix techniques structurants du projet, avec leur
contexte, les alternatives écartées, et la justification retenue. Contrairement
à `journal_projet.md` (chronologique, mélange décisions/tests/incidents), ce
fichier n'indexe que les décisions elles-mêmes -- pensé pour être consulté
rapidement, ou repris directement dans le mémoire.

---

## Infrastructure & cloud

### Azure plutôt qu'AWS
**Contexte** : choix du cloud cible dès la conception initiale du projet.
**Alternative écartée** : AWS.
**Décision** : Azure.
**Justification** : alignement avec le marché français des grands comptes et
ESN ciblés par la recherche d'emploi (critère pondéré à 25% dans le
benchmarking de la Partie 1 du mémoire).

### GitHub Actions plutôt que Jenkins (pour ce projet)
**Contexte** : choix de l'outil CI/CD.
**Alternative écartée** : Jenkins (utilisé sur un autre projet du portfolio,
volontairement, pour diversifier les compétences démontrées).
**Décision** : GitHub Actions pour SNCF, avec trois workflows dans
`.github/workflows/` : `ci.yml` (8 contrôles obligatoires sur chaque pull
request vers `main`), `deploy.yml` (plan Terraform manuel) et `docs.yml`
(publication du site de documentation sur GitHub Pages).
**Justification** : adoption 2026 mesurée à 33% contre 28% pour Jenkins en
France. Le dépôt GitHub porte aussi la protection de `main` (ruleset),
Dependabot et la notification Slack ; le détail et l'historique sont dans les
entrées du 21/10 et du 03/11 plus bas.

### Apache Kafka officiel plutôt que Bitnami
**Contexte** : choix de l'image Docker Kafka pour le développement local.
**Alternative écartée** : image Bitnami (utilisée initialement).
**Décision** : `apache/kafka:3.7.0`.
**Justification** : Bitnami a fermé l'accès gratuit à ses images versionnées
depuis août 2025 -- image officielle plus pérenne pour un projet destiné à
être repris/démontré sur plusieurs mois.

### Installation Airflow via Docker plutôt que pip local
**Contexte** : mise en place de l'orchestration.
**Alternative écartée** : `pip install apache-airflow` en local.
**Décision** : conteneur Docker dédié (`Dockerfile.airflow`).
**Justification** : l'installation locale a déclenché une cascade de
compilations depuis les sources (Rust, puis LLVM/Clang complet, potentiellement
plusieurs heures) à cause d'une toolchain système désynchronisée. Docker isole
le problème -- même stratégie déjà appliquée pour Kafka/Bitnami. Plus proche de
la vraie pratique en entreprise (Airflow tourne presque toujours en conteneur
en production).

### Airflow standalone plutôt qu'une configuration multi-services
**Contexte** : architecture du service Airflow dans `docker-compose.yml`.
**Alternative écartée** : services séparés (Postgres + scheduler + api-server +
triggerer + dag-processor), plus proche d'un déploiement de production.
**Décision** : un seul service, commande `airflow standalone` (scheduler +
api-server + base SQLite en un seul processus).
**Justification** : suffisant pour du développement local ; la complexité
d'une configuration multi-services de production n'apporte rien à ce stade et
retarderait la mise en place réelle des DAGs. Le déploiement Azure final
utilisera de toute façon un Airflow managé (hors Docker Compose).

---

## Ingestion & traitement des données

### Architecture multisource dès la conception
**Contexte** : conception initiale du pipeline.
**Décision** : deux flux distincts (API temps réel + 5 jeux historiques),
chacun avec son propre chemin Bronze/Silver, convergeant en Gold.
**Justification** : un flux temps réel seul ne permet aucune analyse de
tendance ni de comparaison au contexte historique -- l'objectif du mémoire
(détection ET compréhension des causes de retard) exige les deux.

### Spark pour tout le pipeline SNCF plutôt que dbt
**Contexte** : choix de l'outil de transformation pour Silver/Gold, y compris
la partie historique (batch, tabulaire) qui aurait pu être un candidat naturel
pour dbt.
**Alternative écartée** : dbt pour la partie historique (Spark pour le reste).
**Décision** : Spark pour l'intégralité du projet SNCF.
**Justification** : (1) dbt ne gère pas nativement le streaming, contrairement
à Spark Structured Streaming, utilisé pour le flux temps réel ; (2) cohérence
d'un seul moteur sur tout le projet, plus simple à défendre en soutenance ;
(3) le risque de propagation d'erreur évoqué initialement ne dépend pas du
choix d'outil mais de la séparation des jobs (déjà garantie par construction).
dbt reste démontré ailleurs dans le portfolio (Leclerc, Olist) -- diversité au
niveau du portfolio global, pas nécessairement à l'intérieur d'un même projet.

### Statuts de perturbation conservés en Silver, filtrés en Gold
**Contexte** : la table Silver temps réel contient des perturbations
`active`, `past` et `future`.
**Alternative écartée** : filtrer sur `active` uniquement dès Silver.
**Décision** : conserver les trois statuts en Silver ; laisser Gold filtrer
selon le besoin métier.
**Justification** : validé a posteriori -- filtrer trop tôt aurait fait perdre
silencieusement 79% des données (répartition réelle observée : 74 future / 415
past / 130 active sur 619 lignes), y compris pour des usages futurs
(tendances, planification) que Silver n'a pas à anticiper.

---

## Modélisation Gold

### Une table Gold = une question métier
**Contexte** : conception des tables Gold.
**Alternative écartée** : une table Gold unique regroupant toutes les
métriques.
**Décision** : trois tables séparées (`realtime_alerts`,
`punctuality_trends`, `disruption_context`), chacune répondant à une question
métier précise.
**Justification** : principe vérifié par recherche externe avant d'écrire le
code -- pratique standard en architecture medallion de production ("une
table, une définition, un cas d'usage" ; frontière Silver/Gold définie par
"cette transformation nécessite-t-elle une connaissance métier ?").

### Jointure géographique consolidée pré/post réforme territoriale 2016
**Contexte** : `gold_disruption_context` joint les perturbations à des
régions historiques.
**Découverte** : le jeu régularité TER mélange des noms de région d'avant et
d'après la réforme territoriale de 2016 (l'historique remonte à 2013), plus
des noms de réseaux commerciaux qui ne sont pas des régions.
**Décision** : table de consolidation explicite (anciennes régions -> région
fusionnée actuelle, basée sur la réforme officielle) ; exclusion volontaire
des noms commerciaux (pas de correspondance officielle vérifiable).
**Justification** : rejeté la correspondance floue (Levenshtein etc.) au
profit d'une liste explicite -- un faux positif (deux régions fusionnées par
erreur) serait pire qu'un faux négatif assumé et documenté.

---

## IA & enrichissement

### Enrichissement LLM mensuel et rétrospectif, pas continu
**Contexte** : rôle de Claude API dans le pipeline.
**Alternative écartée** : enrichissement à chaque perturbation, en continu.
**Décision** : job mensuel, indépendant des alertes temps réel (qui restent
fonctionnelles sans lui).
**Justification** : le coût réel (~0,70$/jour en continu) n'était pas le
facteur limitant -- le choix reflète le rôle voulu (récapitulatif rétrospectif
pour du reporting, pas un outil d'alerte en direct, qui nécessiterait une
fraîcheur incompatible avec un cycle mensuel).

### Isolation Forest pour la détection d'anomalies (flux temps réel)
**Contexte** : choix d'algorithme pour la détection automatique d'anomalies
sur les métriques de pipeline.
**Alternatives comparées** : distance de Mahalanobis, One-Class SVM, Local
Outlier Factor (grille à 5 critères).
**Décision** : Isolation Forest (score 88/100), Mahalanobis en 2e position
(72/100).
**Justification** : ne suppose aucune distribution particulière des données
(contrairement à Mahalanobis, qui suppose une forme ~gaussienne) ; robuste
avec un historique de runs encore modeste ; standard de facto en production
pour ce cas d'usage.

### Détection d'anomalies à deux vitesses selon la source
**Contexte** : les deux sources de données n'accumulent pas d'historique de
runs au même rythme (temps réel : continu ; historique/LLM : mensuel).
**Décision** : Isolation Forest pour le flux temps réel (une fois ~50-100
runs accumulés) ; seuils statistiques uniquement pour le flux mensuel.
**Justification** : un modèle ML entraîné sur un flux mensuel n'atteindrait le
volume minimum nécessaire (~50-100 échantillons) qu'après environ 4 ans --
hors de portée du calendrier du mémoire. Présenter un tel modèle comme "IA"
aurait été un habillage sans fondement statistique réel (ML-washing).

### RAG écarté pour l'instant
**Contexte** : réflexion sur l'ajout d'une "profondeur IA" supplémentaire.
**Décision** : non retenu dans le périmètre actuel.
**Justification** : le corpus disponible (résumés LLM mensuels) est encore
trop petit (~6500 phrases/an) pour justifier une architecture de retrieval --
un simple filtre SQL + prompt classique suffit. Si repris plus tard,
Databricks AI Search (natif à l'écosystème déjà en place) serait le choix
architectural cohérent plutôt qu'un vector store externe.

### Pas de revendication "Data Mesh"
**Contexte** : question sur l'application du concept de Data Mesh au projet.
**Décision** : ne pas revendiquer une architecture Data Mesh complète.
**Justification** : le Data Mesh est fondamentalement organisationnel
(propriété décentralisée par équipes, gouvernance fédérée) -- incompatible
avec un projet à un seul contributeur. Seul le principe "data as a product"
est authentiquement appliqué (via la conception des tables Gold), sans en
tirer une revendication plus large qui affaiblirait la crédibilité en
soutenance face à un jury connaissant le concept.

---

## Orchestration Airflow

### 4 DAGs séparés plutôt qu'un DAG unique
**Mise à jour 03/11/2026** : le projet compte aujourd'hui 6 DAGs : ces 4 DAGs de traitement, le DAG utilitaire `pipeline_complet_manuel` et `gouvernance_rgpd` (rétention et purge, voir `notes/politique_retention.md`).

**Contexte** : orchestration du pipeline complet (ingestion, transformation,
historique, enrichissement).
**Alternative écartée** : un DAG unique déclenchant tout le pipeline sur un
seul planning.
**Décision** : 4 DAGs indépendants, chacun avec sa propre fréquence
(`ingestion_bronze_temps_reel` horaire, `silver_gold_temps_reel` toutes les
4h, `historique_mensuel` et `enrichissement_llm_mensuel` mensuels).
**Justification** : chaque fréquence répond à une contrainte réelle et
différente (fraîcheur des alertes, marge d'entraînement Isolation Forest,
cadence de publication SNCF, maîtrise du coût LLM). Les fusionner en un DAG
unique aurait forcé tous les traitements sur le même rythme -- ex.
réenrichissement LLM 24 fois par jour au lieu d'une fois par mois,
contredisant une décision prise et documentée séparément.

### DAG utilitaire de déclenchement manuel (5e DAG)
**Contexte** : besoin identifié de pouvoir relancer les 4 DAGs d'un coup, à la
demande (démonstration soutenance, test de bout en bout), sans modifier leurs
plannings automatiques respectifs.
**Décision** : `pipeline_complet_manuel`, `schedule=None` (jamais de
déclenchement automatique), utilisant `TriggerDagRunOperator` pour enchaîner
les 4 DAGs en séquence sur demande explicite.
**Justification** : répond au besoin ponctuel sans dupliquer ni contredire la
logique de fréquences déjà justifiée -- les deux mécanismes coexistent sans
conflit, chacun répondant à une question différente ("quand le pipeline
tourne-t-il en production" vs "comment tout relancer à la main quand j'en ai
besoin"). Point de vigilance appliqué : `deferrable=False` forcé
explicitement sur chaque tâche pour éviter un bug documenté d'Airflow 3.x
(blocage indéfini en état "deferred" avec `wait_for_completion=True`).

---

## Sécurité & gestion des secrets

### Vérification systématique de git status avant tout commit touchant des identifiants
**Contexte** : un `.gitignore` créé avec un chemin relatif incorrect (motif
doublement imbriqué, sans effet réel) a laissé passer un secret Azure
(`ARM_CLIENT_SECRET`) dans un commit, sans qu'aucune erreur ne le signale au
moment de l'écriture du fichier.
**Décision** : avant tout commit dans un dossier contenant des identifiants
(`.env`, `.env.terraform`...), vérifier explicitement le contenu de `git
status`/`git add` -- jamais supposer qu'un `.gitignore` fonctionne du simple
fait qu'il existe.
**Justification** : un `.gitignore` mal placé échoue silencieusement --
aucune erreur, aucun avertissement, juste une protection qui ne protège rien.
Seule une vérification active de la liste réelle des fichiers avant commit
aurait détecté le problème plus tôt (elle l'a fait, mais après le premier
commit fautif, pas avant).
**Remédiation appliquée** : révocation immédiate du secret exposé (`az ad sp
credential reset`) en priorité absolue, indépendamment du nettoyage de
l'historique Git -- un secret qui a fuité se révoque, il ne se cache pas
mieux.

---

## Réseau

### VNet explicite plutôt que réseau géré automatiquement par chaque service
**Contexte** : Databricks et AKS peuvent chacun créer leur propre réseau
isolé automatiquement, sans configuration Terraform dédiée.
**Alternative écartée** : laisser chaque service gérer son réseau
séparément (plus simple à écrire, mais services isolés les uns des autres,
tout le trafic entre eux transiterait par internet public).
**Décision** : un VNet unique, avec des sous-réseaux dédiés par service.
**Justification** : permet une connectivité privée entre Databricks, AKS et
ADLS Gen2 (jamais via internet public) -- pattern attendu en architecture de
production réelle, pas un raccourci de POC. Coût nul : un VNet n'est pas une
ressource facturée en soi, contrairement à AKS ou Databricks -- aucun
compromis budgétaire à faire sur ce choix précis.

---

## CI/CD Terraform

### Plan automatique, apply/destroy strictement manuels
**Statut : remplacée le 21/10/2026.** Le plan automatique sur les pull
requests et les jobs `apply`/`destroy` de `deploy.yml` ont été retirés tant
que le state Terraform est local (voir « 2026-10-21 — Apply/destroy retirés
de la CI »). Aujourd'hui `deploy.yml` ne propose qu'un plan manuel, et la
validation automatique du code Terraform est faite par le job
`terraform-validate` de `ci.yml`. Le texte ci-dessous est conservé comme
historique de la décision du 19/08.

**Contexte** : mise en place du pipeline CI/CD pour l'infrastructure
Terraform, après une session ayant révélé des coûts réels et 6 erreurs
corrigées lors d'un apply manuel (voir notes/incidents_2026-08-19.md).
**Alternative écartée** : apply automatique sur merge vers main (pattern
GitOps classique).
**Décision** : `terraform plan` automatique sur chaque push/PR touchant
`infra/terraform/` (gratuit, sans risque) ; `apply` et `destroy`
déclenchés uniquement via `workflow_dispatch` (action manuelle explicite
depuis GitHub), protégés par une règle d'approbation d'environnement.
**Justification** : un push accidentel ne doit jamais pouvoir créer ou
détruire de l'infrastructure facturée sans supervision humaine directe --
le pattern GitOps classique (auto-apply sur merge) est adapté à des
équipes avec une infrastructure stable et un budget de production réel,
pas à un projet académique en développement actif sur un compte étudiant
à crédit limité.

---

## Monitoring

### Azure Monitor managed service for Prometheus + Azure Managed Grafana
**Contexte** : le plan d'architecture d'origine laissait le choix ouvert
entre Prometheus/Grafana auto-hébergé et Azure Monitor, jamais tranché ni
construit -- redécouvert tardivement dans le projet.
**Alternatives écartées** :
- Prometheus/Grafana auto-hébergé sur AKS : nécessiterait un nœud/pool
  supplémentaire, risquant de reproduire le problème de quota vCPU déjà
  rencontré (3 familles de VM refusées avant `Standard_D2s_v6`, voir
  notes/incidents_2026-08-19.md).
- Azure Monitor classique seul (sans PromQL/Grafana) : solution de repli
  initiale, moins riche pour démontrer une compétence Prometheus/Grafana en
  entretien.
**Décision** : Azure Monitor managed service for Prometheus (facturé à
l'ingestion/requête, pas à l'hébergement) + Azure Managed Grafana (service
managé, intégration native).
**Justification** : élimine le risque de quota (aucun nœud dédié requis
pour Prometheus lui-même) tout en conservant un vrai PromQL et un vrai
Grafana -- combine la contrainte de coût du compte étudiant avec la valeur
de démontrer ces deux outils, largement utilisés en entreprise.

---

## Stockage

### Chemin de base calculé dynamiquement, hors de /tmp
**Contexte** : toutes les tables Delta du projet vivaient sous `/tmp/delta`
depuis la conception initiale -- jamais questionné jusqu'à ce qu'un
incident révèle que macOS vide intégralement `/tmp` à chaque redémarrage
du Mac (voir notes/incidents_2026-08-21.md, incident n°3).
**Alternative écartée** : garder `/tmp/delta` avec une sauvegarde
périodique manuelle -- rejeté, un mécanisme de contournement n'aurait pas
supprimé le risque, seulement retardé la prochaine perte de données.
**Décision** : chemin de base calculé depuis l'emplacement de `config.py`
lui-même (`<racine_projet>/data/delta`), jamais sous un dossier système
volatile.
**Justification** : fonctionne identiquement sur l'hôte et dans le
conteneur Airflow sans montage Docker séparé (le dossier projet entier est
déjà monté) -- simplifie `docker-compose.yml` en plus de corriger le
problème de fond. `data/` exclu du suivi Git (fichiers binaires, pas de
valeur à versionner).

---

## Restitution — traitement des valeurs manquantes

### NULL sur region_taux_historique_moyen (trip canceled) — géré côté Power BI, pas corrigé en pipeline
**Contexte** : 8 lignes (annulations totales, gold_disruption_context) ont
`region_taux_historique_moyen` NULL -- caractéristique réelle (aucune gare
affectée à géolocaliser pour une annulation complète), pas un bug.
**Décision** : documenté via une mention en bas de page Power BI plutôt
qu'un correctif de pipeline -- gain marginal ne justifiant pas le temps
à ce stade du projet.
**Point de vigilance noté** : `nb_regions_affectees` (NULL) et
`nb_affected_stations` (0, via coalesce déjà appliqué) traitent la même
situation différemment -- à harmoniser si une comparaison directe des deux
métriques est faite un jour.

---

## Orchestration

### pipeline_complet_manuel mis de côté (deuxième incident)
**Contexte** : bloqué en `queued` permanent lors d'un déclenchement
multiple accidentel (26/08) -- cause racine non identifiée avec certitude,
deuxième incident réel sur ce DAG après celui du 17/08.
**Décision** : préférer le déclenchement direct des DAGs individuels
(`ingestion_bronze_temps_reel`, `silver_gold_temps_reel`...) plutôt que le
wrapper, jusqu'à investigation plus poussée.
**Statut** : DAG conservé dans le projet (documente une intention
d'orchestration manuelle complète), mais déconseillé en pratique pour
l'instant.

### Base de métadonnées Airflow -- persistance non appliquée (ouvert)
**Contexte** : `docker-compose down` + `up` efface entièrement la base
interne d'Airflow (contrairement à `restart`, qui la préserve) --
découvert le 26/08 après un `no such table: dag`.
**Correction proposée, non appliquée** : volume dédié
(`./airflow_metadata:/opt/airflow/persistent_db`) +
`AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` pointant dessus.
**Statut** : traité le 08/09/2026 par un volume nommé Docker (`airflow_home`),
voir « 2026-09-08 — Stratégie de persistance des volumes Docker » plus bas.
La solution retenue diffère de la correction proposée ici (bind mount
`airflow_metadata`).

---

## Power BI / Fabric — mécanisme de rafraîchissement confirmé

### Direct Lake : rapport auto-actualisé, alimentation des tables manuelle
**Contexte** : clarification nécessaire sur ce qui se passe quand les
données sources évoluent (nouvelles perturbations Kafka) après la
construction du rapport.
**Confirmé** : en mode Direct Lake, le rapport lit l'état courant des
tables Delta à chaque ouverture -- aucune reconstruction du rapport
nécessaire quand les données changent. Distinction claire entre "le
rapport" (construit une fois, stable) et "les données" (à rafraîchir
régulièrement).
**Limite persistante** : l'alimentation des tables reste manuelle en 3
étapes (export → upload → Load to Tables), tant que le blocage Service
Principal (voir board Trello, "Problèmes et requêtes") n'est pas levé.

---

## Power BI — architecture double, Fabric + Desktop (01/09)

### Contexte
L'essai Microsoft Fabric expire ~mi-octobre 2026. À l'expiration, les
éléments Fabric (Lakehouse, Direct Lake) deviennent inutilisables, avec
seulement 7 jours de grâce pour récupérer les données avant risque de perte.
Une capacité payante (F2 minimum, ~262$/mois) est hors budget étudiant.

### Décision
Deux architectures de restitution maintenues en parallèle :
1. **Fabric / Direct Lake** (déjà construite) -- conservée comme démonstration
   technique de ce mode de fonctionnement, pas comme dépendance du projet
2. **Power BI Desktop / Import** (nouvelle) -- fichiers Parquet locaux via
   connecteur Dossier, 0€ durablement, aucune dépendance à une capacité cloud

### Justification
Import préserve automatiquement relations/clés/mesures DAX à chaque
actualisation, tant que le schéma (noms de colonnes, types) reste stable
entre exports -- pas de reconstruction nécessaire à chaque nouvelle donnée.

### Conséquence pour le portfolio
Permet de présenter les deux architectures en entretien comme un choix
raisonné (compromis coût/performance/pérennité), plutôt que de subir la
perte du travail Fabric à l'expiration de l'essai.

---

## Power BI — TREATAS plutôt que relation bidirectionnelle (03/09)

### Contexte
Mesure `Nb Perturbations par Région et Niveau` (tableau croisé région ×
alert_level) renvoyait le même total partout -- diagnostic : la relation
gold_disruption_by_region -> gold_disruption_context existe bien
("Plusieurs à un"), mais en direction de filtre "Une seule", donc un
filtre posé côté by_region n'atteint jamais context.

### Deux options pesées
1. Passer la relation en filtrage bidirectionnel ("Les deux")
2. Garder le filtrage à sens unique, transporter le filtre région
   explicitement via TREATAS dans les mesures qui en ont besoin

### Décision : option 2, TREATAS
Changer la direction du filtre si tard dans la construction du dashboard
aurait un effet global sur tout le modèle (risque de résultats gonflés
sur d'autres mesures déjà validées, via by_region qui a plusieurs lignes
par perturbation) -- non retestable entièrement dans le temps restant.
TREATAS confine le changement à la seule mesure qui en a besoin, rend le
filtre explicite plutôt qu'implicite dans le modèle.

### Principe retenu
Une relation change le comportement de tout le modèle ; une formule DAX
change le comportement d'une seule mesure. Préférer la formule ciblée
quand le risque de duplication est réel et le temps de retest limité.

---

## Power BI — granularités mélangées dans gold_punctuality_trends (03/09)

### Contexte
La table combine 5 jeux de données (TER région, Intercités liaison, TGV
national/axe/liaison) via un système scope_type/scope_value pensé pour
l'analyse ligne à ligne -- pas conçu à l'origine pour un agrégat "toutes
compagnies confondues" sans risque de double comptage.

### Découverte du 03/09
scope_value mélange en plus, au sein du seul scope_type="region" (TER),
des appellations pré-2016 et des régions déjà fusionnées post-2016 --
chevauchement potentiel non quantifié.

### Décision
Isoler le périmètre exact du risque avant de corriger : vérifié que
gold_disruption_context (source de la carte et des tableaux Pages 2/3)
n'est pas affecté, seule gold_punctuality_trends l'est. Visuel construit
avec titre explicite plutôt que bloquant. Correction de fond (table de
correspondance ancien/nouveau découpage, ou re-agrégation à la source)
reportée à une session dédiée -- à traiter avant la rédaction du mémoire
si ce visuel y figure.

## 2026-09-08 — Stratégie de persistance des volumes Docker (Airflow)

**Contexte** : deux besoins différents de persistance sur le service
`airflow` du `docker-compose.yml` — l'état interne critique (métadonnées,
compte admin, historique DAG runs) et un cache de performance (dépendances
Ivy/Spark, re-téléchargées à chaque rebuild d'image).

**Décision** : séparer les deux plutôt que tout mettre dans un seul volume.

- État critique (`/opt/airflow`) → **volume nommé Docker** (`airflow_home`).
  Géré entièrement par Docker, persiste à travers un `down` (sans `-v`), pas
  besoin d'accès direct depuis l'hôte.
- Cache de performance (`/home/airflow/.ivy2.5.2`) → **bind mount local**
  (`./.ivy_cache`). Nécessaire car Docker Desktop Mac crée les volumes nommés
  avec propriétaire `root`, incompatible avec l'utilisateur non-root du
  conteneur Airflow custom (`Dockerfile.airflow`) — écriture refusée sinon
  (`FileNotFoundException` constaté). Un bind mount hérite des permissions du
  dossier hôte, pas de ce problème.

**Alternative écartée** : tout mettre dans un seul volume nommé — plus simple
à écrire, mais se heurte au même problème de permissions sur le sous-dossier
Ivy.

**Alternative écartée** : `chown`/`chmod` du volume au démarrage via un
entrypoint custom dans le Dockerfile — plus "propre" en théorie, mais
complexité additionnelle non justifiée par le gain (quelques secondes par
run) vu le temps disponible avant la soutenance.

**Portée** : ce pattern (bind mount pour tout conteneur custom non-root qui
a besoin d'écrire dans un volume) est directement réutilisable pour Leclerc,
en particulier pour les conteneurs Airbyte OSS auto-hébergés.

## 2026-09-11 — Une policy Key Vault par identité, jamais partagée

**Contexte** : Key Vault en mode Access Policies (pas RBAC) n'autorise
qu'une seule entrée par identité. Le projet a deux identités distinctes
qui doivent y accéder : le Service Principal Terraform (`ARM_*`, gère les
secrets) et l'identité personnelle de Franck en développement local (lit
seulement).

**Erreur commise puis corrigée** : modifier la policy existante du
Service Principal pour y mettre une autre identité, au lieu de créer un
second bloc — a failli retirer l'accès de gestion des secrets au
Service Principal réel.

**Règle retenue** : chaque identité qui accède à Key Vault a son propre
bloc `azurerm_key_vault_access_policy`, avec les permissions minimales
réellement nécessaires (`Get` seul pour une lecture applicative, jamais
les permissions de gestion `Set`/`Delete`/`Purge` réservées à l'outil qui
provisionne). Ne jamais réutiliser/écraser le bloc d'une identité pour en
représenter une autre, même temporairement.

**Portée** : directement réutilisable pour Leclerc — même logique dès
qu'un service applicatif (ex. dbt) et un outil d'infra (Terraform) doivent
tous deux accéder à un même coffre de secrets, quel que soit le fournisseur
cloud.

## 2026-09-11 — Outillage local : deux wrappers Docker, deux sources de credentials (référence, pas une décision de ce jour)

**Contexte** : découvert en dépannant le CI/CD, pas décidé aujourd'hui —
architecture déjà en place depuis une session antérieure jamais
documentée. Capturé ici pour ne pas re-perdre de temps si la confusion
revient.

**État actuel** :
- `az` (fonction `.zshrc`) → conteneur Docker `mcr.microsoft.com/azure-cli`,
  session persistée via `~/.azure` monté en volume — une fois connecté,
  reste valide entre les invocations.
- `terraform` (fonction `.zshrc`) → conteneur Docker `hashicorp/terraform:1.9`,
  credentials Azure (`ARM_*`) injectés via un fichier `.env.terraform`
  local (`infra/terraform/`, ignoré par Git), rechargé à chaque invocation
  si présent dans le dossier courant.

**Pourquoi ça a semé la confusion le 11/09** : les deux fonctions
paraissent symétriques (même fichier, même principe Docker) mais
reposent sur deux mécanismes de credentials différents — l'un sur une
session persistée, l'autre sur un fichier `.env` rechargé à chaque appel
et sensible au dossier courant. `env | grep ARM_` ne reflète donc que ce
qu'un appel précédent de `terraform` a chargé dans la session shell en
cours, pas une vérité permanente ni globale.

**Portée** : à garder en tête pour Leclerc si un outil similaire (ex. dbt
conteneurisé) est mis en place — préférer un mécanisme de credentials
unique et cohérent entre tous les outils Dockerisés locaux plutôt que de
répliquer ce mélange.

## 2026-09-12 — Choix d'exécuteur et de distribution des DAGs (Helm Airflow)

**Executor : `KubernetesExecutor` plutôt que `CeleryExecutor`** (défaut
du chart). CeleryExecutor déploie une architecture distribuée (workers
permanents + Redis comme file d'attente) — pertinent pour une charge de
travail soutenue et variable, surdimensionné pour un cluster à 1 nœud
et un volume de DAGs modeste. KubernetesExecutor lance un pod éphémère
par tâche, à la demande — plus proche en esprit du mode `standalone`
local, moins de pièces à maintenir.

**Distribution des DAGs : intégrés à l'image Docker plutôt que
git-sync.** Le chart propose nativement un sidecar `git-sync` qui
synchronise les DAGs depuis GitHub en continu — pertinent pour une
équipe où les DAGs évoluent fréquemment. Les 6 DAGs de ce projet sont
stables d'ici la soutenance ; le principal scénario de changement (un
bug applicatif à corriger) se résout par un cycle build/push/rollout de
quelques minutes, pas par une synchronisation continue. Choix
délibérément plus simple, cohérent avec le stade du projet (portfolio +
mémoire, pas une équipe en production).

**Portée** : le pattern identité (`kubelet_identity` pour tout accès
Azure depuis un pod, jamais `identity` du cluster) et le pattern
stockage (`ReadWriteMany` nécessite une storageclass de type fichier
comme `azurefile`, jamais le disque `default`) sont directement
réutilisables pour tout futur déploiement Kubernetes sur Azure,
indépendamment de ce projet.

## 2026-09-14 — Périmètre du dashboard Streamlit : santé des données, pas infra ni ML

**Contexte** : avec Grafana (infra Kubernetes) déjà en place, le rôle de
Streamlit restait à définir précisément pour ne pas faire doublon.

**Décision** : Streamlit couvre la couche que ni Grafana (métriques
Kubernetes/CPU/mémoire, aucune visibilité sur le contenu des tables) ni
Power BI (analytics business finis, pas d'état opérationnel du
pipeline) ne couvrent — fraîcheur, volume et qualité de chaque table
Delta, medallion par medallion.

**Angle ML/LLM volontairement différé** : bien que prévu dans la
structure (onglet dédié, déjà présent), aucune donnée réelle n'existe
encore (Isolation Forest jamais entraîné, `enrichissement_llm_mensuel`
jamais exécuté) — afficher cet onglet avec du contenu aurait nécessité
soit des données factices, soit d'attendre. Choix : structure prête,
contenu vide avec message explicite, activation automatique sans
retouche de code une fois ces pipelines réellement lancés.

**Mise à jour 03/11/2026** : l'onglet ML affiche désormais les résumés
mensuels générés par Claude. L'Isolation Forest reste en attente d'un
historique suffisant. Un onglet « Carte » a été ajouté (voir l'entrée du
03/11 en fin de page).

## 2026-09-14 — Pools Airflow pour throttler des jobs Spark concurrents

**Contexte** : `historique_mensuel` lance dynamiquement une tâche
`silver_*` par dataset (boucle sur `DATASETS`), sans dépendance explicite
entre elles — Airflow les exécute donc en parallèle par défaut. Sur un
déploiement `standalone` (scheduler + workers dans le même conteneur,
ressources partagées), plusieurs jobs Spark simultanés se sont révélés
tués silencieusement (SIGKILL, aucun traceback) par manque de ressources.

**Décision** : un pool Airflow dédié (`spark_silver_pool`, 1 slot),
assigné uniquement aux tâches lourdes (`silver_*`, celles qui lancent
Spark) via l'argument `pool=` sur chaque `BashOperator`. Les tâches
légères (`load_*`) restent hors du pool, toujours parallèles.

**Pourquoi un pool plutôt qu'un séquencement explicite dans le DAG** :
un pool limite la concurrence sans changer la structure logique du
graphe (`load >> silver >> gold` reste inchangé pour chaque dataset) --
pas besoin d'ajouter des dépendances artificielles entre les 5 chaînes
indépendantes juste pour les forcer à s'exécuter l'une après l'autre.

**Portée** : pattern directement réutilisable pour tout futur DAG qui
lance plusieurs jobs Spark en parallèle sur un environnement à
ressources limitées (standalone local, ou même AKS avec un seul nœud).

## 2026-10-21 — CI sans secret ni service externe, contrôles obligatoires sur `main`

**Contexte** : la seule CI existante (`deploy.yml`) ne couvrait que le
Terraform et dépendait des secrets Azure ; le code Python, les DAGs et
l'image Docker n'étaient vérifiés nulle part, et `main` acceptait les
push directs. Sur le projet Leclerc, une CI dépendante de Snowflake venait
de casser à la fin de l'essai gratuit.

**Décision** : un `ci.yml` déclenché sur chaque pull request vers `main`,
sans filtre de chemins et sans aucun secret, avec quatre jobs :
`dag-tests` (les 6 DAGs se chargent, un DAG par fichier, `dag_id`
uniques), `lint` (ruff), `terraform-validate` (`fmt -check`,
`init -backend=false`, `validate`) et `docker-build` (build de
`Dockerfile.airflow` sans push, puis vérification de Java, PySpark,
Delta et Airflow dans l'image). Les quatre sont obligatoires via un
ruleset sur `main` : pull request obligatoire, 0 approbation (projet mené
seul), liste de contournement vide.

**Versions figées partout** : Python 3.12, Airflow 3.3.1 avec son fichier
de contraintes (comme `Dockerfile.airflow`), Terraform 1.9.8 avec
`.terraform.lock.hcl`, ruff 0.17.1, `ubuntu-24.04`, `checkout@v5`,
`setup-python@v6`. Une nouvelle version d'outil ne doit pas faire passer
la CI au rouge sans changement de code.

**Alternatives écartées** :
- Filtres `paths` par job : un contrôle obligatoire qui ne se lance pas
  reste « en attente » et bloque la PR. Les quatre jobs durent chacun
  une minute au plus.
- Tester contre Kafka, Event Hubs ou l'API SNCF réels : lent, fragile, et
  dépendant de services qui peuvent disparaître.
- Exiger une approbation : impossible d'approuver sa propre PR.

**Limites** : aucun test ne vérifie encore la logique des transformations
Spark (prochain contrôle à ajouter, avec Java 17 sur le runner). Les
tests de DAGs vérifient le chargement et l'unicité, pas encore la
structure de chaque DAG (tâches, ordre, relances).

---

## 2026-10-21 — Apply/destroy retirés de la CI tant que le state Terraform est local

**Contexte** : `deploy.yml` (décision du 19/08) proposait `apply` et
`destroy` en déclenchement manuel. Or aucun bloc `backend` n'est
configuré : le state est local. Un runner GitHub part sans state.

**Décision** : `deploy.yml` est réduit à un `terraform plan` en
déclenchement manuel. `apply` et `destroy` sont retirés et laissés en
commentaire avec la condition de réactivation. Ils se font uniquement en
local, là où se trouve le state. La validation automatique du code
Terraform passe par `terraform-validate`, sans secret.

**Pourquoi** : un `apply` depuis GitHub aurait créé des ressources Azure
facturées, puis perdu le state à la fin du run ; aucun `destroy` n'aurait
pu les retrouver. Le plan automatique sur les PR a aussi été retiré : sans
state partagé, il annonçait la création de toutes les ressources, ce qui
ne reflète pas l'état réel.

**Condition de réactivation** : un backend `azurerm` (Storage Account et
container dédiés au state, avec verrouillage), puis remise des jobs et de
la protection d'environnement `production`.

**Mise à jour du 2026-12-06** : condition remplie (state distant, jobs remis
dans `deploy.yml` avec l'environnement protégé `azure-deploy`) ; voir
l'entrée du 2026-12-06 « State distant, OIDC et workflows de déploiement ».


---

## 2026-11-03 — Cinq contrôles de plus, Dependabot, Slack, dimensionnement du serveur

**Contexte** : après les 4 premiers contrôles du 21/10, la CI ne couvrait
ni les tests unitaires, ni la détection de secrets, ni la validation du
`docker-compose.yml`, et personne n'était prévenu d'un échec.

**Décisions** :
- `main` exige désormais 7 contrôles : `dag-tests`, `unit-tests`, `lint`
  (ruff), `secret-scan` (Gitleaks), `terraform-validate`,
  `compose-validate`, `docker-build`.
- Dependabot ouvre chaque semaine des pull requests pour pip, GitHub
  Actions, Docker et Terraform. Chacune passe par les 7 contrôles et se
  relit avant fusion.
- `notify-slack` publie le résultat de la CI dans Slack. Il n'est pas
  exigé pour la fusion : une panne de Slack ne doit pas bloquer le code.
  Il est ignoré pour les pull requests de Dependabot.
- Stack conservée : PySpark, Delta, Kafka, Airflow. Pas de réécriture en
  dbt et PostgreSQL.
- Mise en ligne sur un serveur : dernière étape, car aucune autre étape
  n'en dépend.

**Dimensionnement mesuré** : environ 6,8 Go au pic de Spark (Airflow
6,02 Gio, Kafka 0,45, Kafka UI 0,33). Avec le système, Docker et les
services annexes, il faut environ 9 à 10 Go, d'où un serveur de 16 Go.

**Limites** : aucun test ne couvre encore les transformations Spark
Bronze, Silver, Gold ; le serveur et son coût restent à choisir.


---

## 2026-11-03 (soir) — Site de documentation, huitième contrôle, carte Streamlit, montées de version

**Contexte** : la documentation du projet n'était lisible que dans le dépôt
GitHub. Le tableau de bord ne montrait pas où se trouvent les perturbations.

**Décisions** :
- Site de documentation MkDocs (thème Material) publié sur GitHub Pages par
  `docs.yml` à chaque fusion dans `main`. Les notes du dépôt sont reprises
  telles quelles (lien symbolique `docs/notes`).
- `docs-build` devient le huitième contrôle obligatoire de `main` : le site
  est construit en mode strict, donc un lien cassé fait échouer la pull
  request.
- Onglet « Carte » du tableau de bord Streamlit : gares touchées par les
  perturbations actives, localisées par jointure sur le code UIC avec le
  référentiel SNCF « gares voyageurs » (2950 gares). 92 % des arrêts sont
  retrouvés ; les cars et les gares étrangères n'y figurent pas. Les
  perturbations « aucun service » n'ont pas d'arrêts détaillés : aucune
  ligne n'est tracée.
- `pandas` épinglé sous la version 3 : l'association pandas 3 et PySpark 4.1
  casse `toPandas()` sur les colonnes de type timestamp.
- Montées de version : les mises à jour mineures et les actions GitHub sont
  fusionnées quand les 8 contrôles passent. Les versions majeures
  d'`anthropic`, de `delta-spark` (qui doit rester aligné sur la version de
  Spark) et d'`azurerm` sont traitées à part, car la CI n'exécute ni Spark,
  ni Delta, ni le client Claude : un test local est nécessaire.

**Limites** : la CI reste aveugle aux ruptures d'exécution de Spark, de
Delta et de l'API Claude ; le serveur de mise en ligne reste à choisir.


---

## 2026-11-04 — Le déploiement continu est la limite assumée du sujet

**Contexte** : après la CI complète, la partie déploiement reste limitée à
un plan Terraform manuel. Il fallait trancher entre automatiser le
déploiement de l'infrastructure Azure (AKS, Databricks, Event Hubs) et
arrêter le périmètre à la CI.

**Décision** : le CD est la limite du sujet, pour une raison de coût. La
chaîne a été déployée et validée une fois sur Azure (10/09/2026, 30
ressources), puis détruite (14/09/2026). La CI reste sans secret ; `apply`
et `destroy` se font en local. Pour aller plus loin, deux voies restent
ouvertes et la décision n'est pas prise : continuer sur Azure (backend
Terraform distant, déploiement automatique) ou déployer sur un serveur privé
(Docker Compose, 16 Go, sans Databricks ni AKS). Le détail des deux voies
est dans `docs/ci_cd.md`.

**Mise à jour du 2026-12-01** : la voie A (Azure) est présentée comme l'option,
avec un essai Databricks sur un compte personnel gratuit avant la soutenance
du 14 décembre 2026 ; la voie B (serveur privé) est l'alternative.

**Mise à jour du 2026-12-06** : la voie A est réalisée pour l'exécution (le
pipeline tourne sur Azure Databricks depuis le 05/12/2026) et le déploiement
continu devient un objectif ; voir les entrées du 2026-12-05 et du 2026-12-06
plus bas.

**Justification** :
- Les volumes sont faibles (environ 1 700 perturbations actives, pic de
  6,8 Go de mémoire pour Spark) ; Databricks est conçu pour des volumes très
  supérieurs, donc le laisser tourner serait surdimensionné.
- Ces services sont facturés en continu sur un compte étudiant à crédit
  limité.
- Le state Terraform est local : un `apply` depuis GitHub perdrait le state.
- L'Isolation Forest n'exige ni cloud ni production : il lui faut 50 à 100
  exécutions accumulées, que produit Airflow sous Docker Compose (toutes
  les 4 heures, environ 8 à 17 jours).

**Ce qu'un CD complet apporterait** (détail et équivalents actuels dans
`docs/ci_cd.md`) : déploiement à chaque fusion, backend Terraform distant,
environnements dev et prod avec approbation, publication de l'image et mise
à jour du cluster, tests après déploiement, retour arrière et détection de
dérive, authentification OIDC sans secret, arrêt automatique pour limiter
les coûts.

**Alternatives écartées** : `apply` automatique sur merge ; infrastructure
Azure laissée en fonctionnement continu.

**Limites** : le tableau de bord montre les données du dernier lancement,
pas un service permanent ; le coût réel de la période du 10 au 14 septembre
reste à chiffrer à partir de l'analyse des coûts Azure ; aucun déploiement
automatique n'existe encore, quelle que soit la voie retenue.


## 2026-11-11 — Alerte Slack sur l'échec des DAGs Airflow

**Contexte** : jusqu'ici, Slack ne recevait que le résultat de la CI
(`notify-slack`). Un échec d'ingestion ou de transformation dans Airflow
n'était visible que dans l'interface, et la documentation affirmait à tort
qu'Airflow prévenait Slack.

**Décisions** :
- Les 5 DAGs planifiés ont un `on_failure_callback` dans `default_args`,
  qui publie le DAG, la tâche, le numéro d'essai et un lien vers l'interface.
  Le DAG `pipeline_complet_manuel` n'en a pas : il ne fait que déclencher
  les autres.
- La fonction est dans `src/monitoring/alerte_slack.py` et non dans
  `dags/`, car `test_dags.py` exige exactement 6 fichiers de DAGs.
- Le webhook est dans `SLACK_WEBHOOK_URL`, lu depuis `.env` (ignoré par Git)
  et transmis au conteneur par `docker-compose.yml`. Un canal dédié, avec son
  propre webhook, sépare les alertes d'exploitation de celles de la CI.
- L'alerte n'est jamais bloquante : sans webhook ou si Slack est en panne,
  la fonction journalise et laisse le pipeline continuer.
- Un test vérifie que chaque DAG planifié a un callback d'échec ; quatre
  tests unitaires couvrent le message, l'absence de webhook, l'envoi et la
  panne de Slack.

**Conséquence** : le message part après la dernière tentative
(`retries` épuisés), pas à la première erreur.

**Alternatives écartées** : réutiliser le webhook de la CI (alertes
mélangées) ; mettre le callback dans un fichier de `dags/` (casse le test
des 6 fichiers).

**Limites** : seuls les échecs de tâches sont signalés. Un DAG qui ne se
lance pas, des données qui n'arrivent plus ou un volume anormal ne
déclenchent pas d'alerte. Sur un serveur, le webhook viendrait d'un
gestionnaire de secrets plutôt que d'un fichier `.env`.


## 2026-12-05 — Exécution sur Azure Databricks avec des Jobs, sans poste local

**Contexte** : le pipeline devait tourner sans le Mac. Airflow sur AKS avait
été validé puis détruit (14/09/2026) pour limiter les coûts ; la voie A
(Azure complet) était l'option retenue depuis le 01/12.

**Décision** : quatre Databricks Jobs, des notebooks fins qui importent `src/`
depuis un dossier Git du workspace (« Extraire » après chaque fusion dans
`main`), un seul cluster partagé de 4 cœurs (Databricks Runtime 15.4 LTS) :
- `sncf-producteur` (continu) : API SNCF vers Event Hubs ;
- `sncf-bronze-streaming` (continu) : Event Hubs vers Bronze ;
- `sncf-silver-gold` (toutes les 10 minutes) : trois tâches chaînées, `silver`,
  `gold`, `gold_context`, avec une relance après 1 minute ;
- `sncf-historique` (à la demande) : hist_bronze, hist_silver, hist_gold.

Alertes natives : e-mail d'échec sur les jobs, seuil de retard de streaming
(50 000 enregistrements) sur Bronze, seuil de durée à 8 minutes sur
Silver-Gold. Les trois modules historiques délèguent leur session Spark au
constructeur de Bronze, qui pose la clé du compte de stockage (chaque
notebook a sa propre session).

**Justification** :
- Les jobs continus redémarrent seuls : vérifié le 05/12 à 07 h 43, après un
  échec de driver, avec l'alerte reçue.
- Alertes, reprises et seuils de durée sont fournis par la plateforme, sans code
  à maintenir.
- Les volumes (environ 1,37 million de lignes Bronze en deux jours, 9 844
  perturbations distinctes au 05/12) tiennent sur un nœud.

**Alternatives écartées** : Airflow sur AKS (détruit, coûteux pour ce volume) ;
serveur privé (voie B, qui reste l'alternative).

**Limites** : un seul nœud partagé par tous les jobs (incident de driver du
05/12, cause non confirmée) ; bibliothèques non épinglées pour éviter un
conflit d'installation sur le cluster partagé ; déploiement fait à la main.
Les DAGs Airflow restent dans le dépôt et la pile Docker Compose locale.


## 2026-12-06 — Silver incrémental : lecture en flux de Bronze et MERGE par perturbation

**Contexte** : Silver relisait toute la table Bronze et réécrivait tout Silver à
chaque cycle (choix « batch complet » écrit dans `silver_transform.py` avant
toute mesure). La durée des cycles croissait avec Bronze : 3 à 4 minutes,
puis 7 min 09 avec `gold_context`, pour un seuil d'alerte à 8 minutes.

**Décision** : lecture en flux de Bronze (`readStream` Delta, trigger
`availableNow`, point d'avancement dans `silver/checkpoints`), puis MERGE sur
`disruption_id` dans `foreachBatch` : la version la plus récente
(`updated_at`) gagne. Les rejets sont ajoutés en `append`. Si Silver n'existe
pas, le premier lot le crée (utile après une destruction de l'infrastructure).
Le job reste lancé en batch par le planificateur.

**Justification** :
- Mesures sur Databricks : 7 min 09 avec Silver complet, 4 min 19 pour le
  premier passage (rattrapage de 1 366 291 lignes en 5 lots), 1 min 16 pour le
  premier cycle normal, job entier de trois tâches.
- Cinq tests du MERGE : création au premier lot, rejeu sans effet, version plus
  récente qui remplace, version plus ancienne qui n'écrase pas, rejets cumulés.

**Alternatives écartées** :
- Filtre sur l'offset Kafka : les offsets sont propres à chaque partition
  d'Event Hubs et ne sont pas comparables entre eux.
- Filtre sur l'horodatage d'ingestion de Bronze : un lot validé après la lecture
  pourrait porter un horodatage antérieur au repère et être manqué.

**Conséquences** :
- Le premier passage (point d'avancement neuf) relit tout Bronze une fois.
- Pour recalculer Silver après un changement de règle (comme le fuseau horaire
  du 23/11), il faut supprimer le point d'avancement et la table Silver, puis
  relancer : un simple rejeu ne remplacerait pas les lignes dont la date
  corrigée devient antérieure.

**Limites** : le rattrapage a traité des lots de 100 000 à 400 000 lignes en
mémoire sur un nœud partagé ; un garde-fou `maxFilesPerTrigger` reste à ajouter.
La stabilité de la durée est à confirmer sur plusieurs cycles.


## 2026-12-06 — Le déploiement continu devient un objectif

**Contexte** : la décision du 2026-11-04 faisait du CD la limite assumée du
sujet, pour une raison de coût et parce que le state Terraform était local.
Depuis, le pipeline tourne sur Azure Databricks avec des jobs créés à la main.

**Décision** : deux parties. Partie 1 : pipeline complet et autonome (alertes,
reprises, Gold complet, Silver incrémental), en place. Partie 2 : un
déploiement continu qui déploie, vérifie puis détruit depuis GitHub Actions,
sans poste local, même pour quelques heures seulement. Ordre prévu : état
Terraform distant, authentification OIDC de GitHub vers Azure, jobs décrits
dans le dépôt (Databricks Asset Bundles, avec bibliothèques épinglées et un
cluster par job), secrets poussés par le workflow, workflow manuel avec
approbation puis workflow de destruction.

**Justification** : le déploiement manuel des jobs a produit plusieurs
incidents (cluster par défaut, conflits de bibliothèques, voir
`notes/incidents_2026-12-05.md`) ; l'infrastructure décrite dans le dépôt les
rend reproductibles. Le coût reste maîtrisé parce que l'infrastructure est
détruite après vérification.

**Alternatives écartées** : `apply` automatique à chaque fusion ;
infrastructure laissée en fonctionnement continu.

**Limites** : aucun déploiement automatique n'existe encore à la date de cette
entrée (voir les trois entrées suivantes du même jour).


## 2026-12-06 — State distant, OIDC et workflows de déploiement

**Contexte** : `apply` et `destroy` étaient retirés de GitHub Actions depuis le
2026-10-21 parce que le state Terraform était local. La condition de
réactivation était un backend `azurerm`.

**Décision** :
- State dans un compte de stockage dédié, groupe `rg-sncf-tfstate`, **hors** des
  ressources gérées : un `destroy` de l'infrastructure ne supprime pas le state.
  Versionnement des blobs activé. Migration du state local avec
  `terraform init -migrate-state`, après une copie de sauvegarde ; le plan
  suivant n'annonçait aucune modification liée à la migration.
- Le backend récupère lui-même la clé du compte via l'API Azure avec le
  principal de service : aucun secret de plus à stocker, aucun rôle de données
  à attribuer.
- Authentification de GitHub vers Azure par OIDC : une identité fédérée sur
  l'application du principal de service, liée à l'environnement GitHub
  `azure-deploy`. Aucun secret client dans GitHub ; seuls l'identifiant client,
  le tenant et l'abonnement sont stockés, en secrets d'environnement (masqués
  dans les journaux, le dépôt étant public).
- `deploy.yml` réécrit : `plan`, `apply` ou `destroy` à la demande ; approbation
  obligatoire de l'environnement `azure-deploy` ; un seul run à la fois
  (`concurrency`) ; plan enregistré puis appliqué tel quel ; `destroy` exige la
  saisie de `DETRUIRE`.
- `deploy-pipeline.yml` : mode `validate` (contrôle du bundle contre le
  workspace réel, sans modification) et mode `deploy` (voir l'entrée sur
  l'Asset Bundle).

**Justification** : un `apply` depuis GitHub ne perd plus le state ; un `destroy`
déclenché depuis GitHub ne détruit pas ce qui permet de le rejouer. Le test
`validate` du 06/12 est passé : connexion OIDC, workspace trouvé, authentification
du CLI Databricks et bundle valide contre le vrai workspace.

**Alternatives écartées** : secret client du principal de service dans GitHub
(plus rapide, mais un secret qui expire et à renouveler à la main ; gardé comme
solution de repli) ; authentification du backend par clé d'accès stockée en
secret.

**Limites** : l'identité fédérée se crée avec le compte utilisateur dans le
portail, le principal de service n'ayant pas le droit de gérer les applications
Entra ID. Le sujet généré par le portail utilise le format à identifiants
numériques de GitHub ; la connexion a été confirmée par un run de test.


## 2026-12-06 — Retrait d'AKS et du registre d'images

**Contexte** : AKS et Container Registry avaient été déployés pour Airflow
(validé en septembre). Depuis le 05/12, le travail d'orchestration est fait par
les Databricks Jobs ; Airflow ne tourne plus nulle part, mais le cluster AKS
restait déployé et facturé (les VM sont le deuxième poste de coût du relevé du
06/12, derrière Databricks).

**Décision** : suppression de `aks.tf`, de `acr.tf`, des trois droits d'accès qui
en dépendaient (lecture Key Vault, Event Hubs, AcrPull) et de deux sorties.
Cinq ressources détruites par `apply` le 06/12 : l'infrastructure passe de 39 à
34 ressources, et le plan suivant ne montre plus aucun écart.

**Justification** : coût sans usage. Les DAGs restent dans le dépôt et la pile
Docker Compose locale, la validation d'AKS en septembre reste documentée.

**Limites** : Grafana managé et le Monitor Workspace, créés pour la supervision
d'AKS, sont toujours déployés (environ 0,80 € par jour) et seront retirés dans
un second temps.


## 2026-12-06 — Asset Bundle Databricks

**Contexte** : les quatre jobs et le cluster avaient été créés à la main. Un
`destroy` du workspace les supprime avec ses notebooks ; rien ne permettait de
les recréer à l'identique.

**Décision** : un Asset Bundle à la racine du dépôt (`databricks.yml`) avec le
cluster (`databricks/resources/cluster.yml`), les quatre jobs
(`databricks/resources/jobs.yml`) et les huit notebooks (`databricks/notebooks/`).
Le cluster partagé reproduit celui en service (nœud unique de 4 cœurs, Runtime
15.4 LTS, secrets lus dans le scope Databricks `sncf`). Les bibliothèques sont
épinglées aux versions de `requirements.txt` et identiques dans toutes les
tâches. L'adresse des alertes est un paramètre, fourni par le workflow : le
dépôt est public. Les notebooks retrouvent `src/` depuis leur emplacement, sans
dépendre d'un dossier personnel.

**Justification** : vérification du schéma des fichiers contre le schéma
officiel du CLI Databricks, puis du mode `validate` contre le vrai workspace.
Le mode `deploy` recopie les secrets du Key Vault dans le scope, déploie le
bundle, attend que le producteur et Bronze tournent, lance la chaîne historique
et un cycle Silver-Gold.

**Alternatives écartées** : un cluster par job (quatre clusters de 4 cœurs
demandent 16 cœurs de quota, non vérifié, et multiplient le coût des jobs
continus) ; laisser les jobs en place sans les décrire dans le dépôt.

**Limites** : le mode `deploy` n'a jamais tourné ; il doit être essayé sur un
workspace neuf, après un `destroy` puis un `apply`, et un premier essai demandera
probablement des ajustements (droits du principal de service dans le workspace,
scope de secrets). Le workflow ne doit pas être lancé en mode `deploy` sur le
workspace actuel : il créerait un second cluster et des doublons des jobs
continus.
