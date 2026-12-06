# Incidents 2026-12-06 — State distant, OIDC et déploiement à la demande

## 1. Tests unitaires de la CI en échec par intermittence

**Symptôme** : sur la pull request du backend, `unit-tests` échoue avec 45
erreurs `JAVA_GATEWAY_EXITED` (Java gateway process exited before sending its
port number) et 31 tests réussis, en 8,75 secondes. Les 45 tests en erreur sont
ceux qui démarrent Spark.

**Cause racine** : non confirmée. Le correctif ne touche aucun code Python
(seul `main.tf` change). Hypothèse : échec passager du téléchargement du JAR Delta
au démarrage de la session Spark sur le runner.

**Fix** : relance du job (« Re-run failed jobs ») : les huit contrôles passent.

**Leçon retenue** : une erreur de démarrage de Spark sur une PR qui ne touche
pas au code est d'abord un échec passager du runner ; relancer avant de
chercher dans le code. Si la panne revient, mettre en cache le JAR Delta.

## 2. Changement fantôme sur AKS dans le plan Terraform

**Symptôme** : après la migration du state, `terraform plan` annonce une
modification de `azurerm_kubernetes_cluster.sncf` (suppression de
`upgrade_settings` dans le pool de nœuds), alors que rien n'a changé dans le
code.

**Cause racine** : Azure a rempli lui-même des réglages de mise à jour par défaut
que le code ne déclare pas ; le fournisseur propose de les remettre à `null`.
Écart sans effet, sans lien avec la migration.

**Fix** : aucun `apply` fait pour ce seul écart. Il a disparu avec le retrait
d'AKS (voir `notes/decisions_architecture.md`, 2026-12-06).

**Leçon retenue** : lire le détail d'un plan avant d'appliquer ; un changement
annoncé n'est pas toujours une vraie modification.

## 3. Lecture du conteneur du state refusée en mode `login`

**Symptôme** : `az storage blob list --auth-mode login` répond « You do not have
the required permissions ».

**Cause racine** : le principal de service n'a pas de rôle de données sur les
blobs du compte. Le backend Terraform, lui, récupère la clé du compte via l'API
Azure : il n'est pas concerné.

**Fix** : `--auth-mode key` pour la vérification manuelle.

**Leçon retenue** : distinguer les droits de gestion d'une ressource des droits
sur ses données.

## 4. Commandes `az` et `terraform` sans Docker lancé

**Symptôme** : `Cannot connect to the Docker daemon` à l'exécution de `az` ou de
`terraform`.

**Cause racine** : sur le poste, ces deux commandes sont des fonctions shell qui
lancent un conteneur Docker ; Docker Desktop n'était pas démarré.

**Fix** : `open -a Docker`, puis attendre que `docker ps` réponde.

**Leçon retenue** : tester `docker ps` avant d'incriminer Azure.

## 5. Le principal de service ne gère pas Entra ID

**Symptôme** : `az ad app list` répond « Insufficient privileges to complete the
operation ».

**Cause racine** : le principal de service déploie des ressources mais n'a pas de
droit sur l'annuaire. L'identité fédérée (OIDC) se crée sur l'application, avec
le compte utilisateur, dans le portail.

**Fix** : création de l'identité fédérée dans le portail (Certificats et secrets,
Informations d'identification fédérées), liée à l'environnement GitHub
`azure-deploy`.

**Leçon retenue** : un principal de service peut tout gérer sauf ce qui définit
son propre accès.

## 6. Sujet OIDC au format à identifiants numériques

**Symptôme** : le formulaire du portail demande l'identifiant du compte GitHub
et celui du dépôt, et génère un sujet de la forme
`repo:<compte>@<id>/<dépôt>@<id>:environment:<nom>`.

**Cause racine** : GitHub introduit un sujet immuable, qui inclut les
identifiants numériques du propriétaire et du dépôt, pour éviter qu'un dépôt
renommé ou recréé reprenne la confiance d'un autre.

**Fix** : saisie des deux identifiants (API publique de GitHub) et conservation
du sujet généré. La connexion a été confirmée par un run de test, puis par le
mode `validate` du workflow Databricks.

**Leçon retenue** : ne pas corriger à la main un sujet généré ; un run de test
de connexion seul suffit à valider.
