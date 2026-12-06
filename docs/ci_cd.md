# CI/CD

## Intégration continue

Chaque pull request vers `main` lance huit contrôles (`.github/workflows/ci.yml`), tous obligatoires pour fusionner (ruleset sur `main`, sans contournement possible) :

- **dag-tests** : les 6 DAGs Airflow se chargent sans erreur, un DAG par fichier, identifiants uniques (Airflow 3.3.1 installé par la CI, alors que l'image de production est en 3.3.2 : à aligner) ;
- **unit-tests** : tous les tests hors DAGs (`pytest tests/ --ignore=tests/test_dags.py`) : client SNCF (mode mock, erreurs HTTP, pagination), producteur Kafka (enveloppe, clé, flush), alerte Slack (message, absence de webhook, envoi, panne), transformations Silver et dates, alertes Gold, export Power BI, résultats d'anomalies et géolocalisation de la carte, sans réseau ni broker ;
- **lint** : analyse statique du code Python avec ruff ;
- **secret-scan** : recherche de secrets dans les commits avec Gitleaks ;
- **terraform-validate** : formatage et validation de la configuration Terraform, sans connexion à Azure ;
- **compose-validate** : validation de `docker-compose.yml` ;
- **docker-build** : construction de l'image Airflow et vérification de Java 17, PySpark, Delta et Airflow à l'intérieur ;
- **docs-build** : construction du site de documentation en mode strict, qui échoue sur un lien cassé.

Dependabot propose chaque semaine les mises à jour des dépendances Python, des actions GitHub, de l'image Docker et de Terraform.

Aucun contrôle ne dépend d'Azure, de Kafka ou de l'API SNCF, et aucun secret n'est à configurer : la CI tourne sur GitHub seul.

Le déploiement passe par deux workflows manuels, tous deux protégés par l'environnement GitHub `azure-deploy` (approbation obligatoire) et authentifiés auprès d'Azure par OIDC, sans secret client :

- `deploy.yml` (Terraform) : `plan`, `apply` ou `destroy`, avec le state dans un compte de stockage distant (groupe `rg-sncf-tfstate`, hors de l'infrastructure : un `destroy` ne le supprime pas). Le plan est enregistré puis appliqué tel quel, et `destroy` exige de saisir `DETRUIRE`.
- `deploy-pipeline.yml` (Databricks) : mode `validate` (contrôle du bundle contre le workspace, sans rien modifier) ou `deploy` (secrets, Asset Bundle, vérification que les jobs tournent).

`azure-login-test.yml` sert à tester la connexion OIDC. Le mode `deploy` n'a pas encore été exécuté de bout en bout (voir `notes/decisions_architecture.md`, 2026-12-06).

## Déploiement continu : périmètre et état

Un déploiement continu complet exige une infrastructure en fonctionnement, facturée en continu sur un compte étudiant à crédit limité. Le choix retenu est donc un déploiement à la demande : il déploie, vérifie, puis détruit, pour ne payer que quelques heures. La chaîne a d'abord été déployée et validée une fois sur Azure (30 ressources créées le 10/09/2026, 37 détruites le 14/09/2026), puis de nouveau en décembre 2026 pour l'exécution sur Databricks.

Le dimensionnement conforte ce choix : environ 1 700 perturbations actives et un pic mesuré de 6,8 Go de mémoire pour Spark, très en dessous des volumes pour lesquels Databricks et AKS sont conçus.

Ce qu'un CD complet apporterait, et ce qui le remplace aujourd'hui :

| Apport d'un CD complet | Ce qui existe aujourd'hui | Pourquoi pas davantage |
|---|---|---|
| Déploiement automatique à chaque fusion dans `main` | Déploiement manuel depuis GitHub Actions (`deploy.yml`, `deploy-pipeline.yml`), avec approbation | Chaque déploiement crée des ressources facturées |
| State Terraform partagé et verrouillé (backend distant) | Fait le 06/12/2026 : state dans un compte de stockage distant, verrouillé | Le state vit hors de l'infrastructure, un `destroy` ne l'efface pas |
| Environnements dev et prod avec approbation | Environnement GitHub `azure-deploy` avec approbation obligatoire ; un seul environnement Azure (`dev`) | Un second environnement Azure doublerait les coûts |
| Publication automatique de l'image et mise à jour du cluster | `docker-build` vérifie l'image à chaque pull request, sans la publier | AKS et le registre d'images ont été retirés du Terraform le 06/12/2026 (Airflow remplacé par les Databricks Jobs) |
| Tests après déploiement (fumée, intégration Spark sur infrastructure réelle) | Vérification intégrée au mode `deploy` (jobs continus en cours, historique, un cycle Silver-Gold), pas encore exécutée de bout en bout | Exige une infrastructure active ; à exécuter sur un workspace neuf |
| Retour arrière et détection de dérive | `destroy` et `apply` rejouables depuis GitHub (confirmation `DETRUIRE`) ou en local ; dérive visible par `plan` | Le state distant le permet |
| Authentification sans secret (fédération OIDC GitHub vers Azure) | Fait le 06/12/2026 : identité fédérée sur l'application du principal de service, aucun secret client dans GitHub | Les identifiants non secrets (client, tenant, abonnement) sont des secrets d'environnement, le dépôt étant public |
| Arrêt automatique pour limiter les coûts | Destruction à la demande après chaque validation (`deploy.yml`, action `destroy`) | Un arrêt planifié reste à ajouter |

### Deux voies pour aller plus loin

Deux voies sont comparées (comparaison détaillée, composant par composant, dans [Deux voies de déploiement](voies_deploiement.md)) :

| | Voie A : continuer sur Azure | Voie B : serveur privé (VPS) |
|---|---|---|
| Principe | Backend Terraform distant, déploiement automatique de l'infrastructure existante (Event Hubs, Databricks, ADLS Gen2) | Docker Compose sur un serveur dimensionné au besoin mesuré (16 Go), sans Databricks ni AKS |
| Ce que le CD ajoute | `apply` depuis GitHub avec state verrouillé, authentification OIDC, environnement avec approbation (réalisés le 06/12/2026) | Job GitHub Actions qui met à jour les conteneurs du serveur après chaque fusion |
| Coût | Services facturés tant qu'ils existent ; un second environnement doublerait les coûts | Un serveur à coût fixe, sans service managé facturé à l'usage |
| Adéquation aux volumes | Surdimensionné pour environ 1 700 perturbations actives | Proportionné au pic de 6,8 Go mesuré |
| Statut | Retenue et réalisée : pipeline exécuté sur Databricks depuis le 05/12/2026, déploiement à la demande en place (mode `deploy` à valider sur un workspace neuf) | Alternative : serveur à choisir |

La décision complète figure dans `notes/decisions_architecture.md` (2026-11-04).

