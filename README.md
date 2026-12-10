# MLOps — Détection d'intrusions réseau en temps réel

![Python](https://img.shields.io/badge/Python-3-3776AB?logo=python&logoColor=white)
![DVC](https://img.shields.io/badge/DVC-data%20versioning-9A55F5)
![MLflow](https://img.shields.io/badge/MLflow-tracking-0194E2?logo=mlflow&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-streaming-231F20?logo=apachekafka&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-database-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-minikube-326CE5?logo=kubernetes&logoColor=white)
![Jenkins](https://img.shields.io/badge/Jenkins-CI%2FCD-D24939?logo=jenkins&logoColor=white)

Pipeline MLOps construit de bout en bout, du jeu de données brut jusqu'à la mise en production supervisée : versionnement du code et des données, entraînement et suivi de modèles, détection temps réel des attaques réseau avec Kafka et Spark Structured Streaming, API de scoring, déploiement Kubernetes, monitoring avec alertes Slack et CI/CD Jenkins.

**Dataset : [CIC-IDS2017](https://www.unb.ca/cic/datasets/ids-2017.html)** — 8 fichiers CSV fusionnés, environ 2,3 millions de flux réseau, 77 caractéristiques par flux et une dizaine de types de trafic (Benign, DDoS, PortScan, Bot, Brute Force, XSS, Injection SQL...).

## Sommaire

- [Objectif du projet](#objectif-du-projet)
- [Architecture globale](#architecture-globale)
- [Le projet, étape par étape](#le-projet-étape-par-étape)
  - [Étape 1 : Mise en place de l'environnement](#étape-1--mise-en-place-de-lenvironnement)
  - [Étape 2 : Versionnement du code avec Git et GitHub](#étape-2--versionnement-du-code-avec-git-et-github)
  - [Étape 3 : Versionnement des données avec DVC et DagsHub](#étape-3--versionnement-des-données-avec-dvc-et-dagshub)
  - [Étape 4 : Préparation des données](#étape-4--préparation-des-données)
  - [Étape 5 : Modélisation et suivi des essais avec MLflow](#étape-5--modélisation-et-suivi-des-essais-avec-mlflow)
  - [Étape 6 : Infrastructure Docker avec Kafka, PostgreSQL et Spark](#étape-6--infrastructure-docker-avec-kafka-postgresql-et-spark)
  - [Étape 7 : Traitement temps réel avec Spark Structured Streaming](#étape-7--traitement-temps-réel-avec-spark-structured-streaming)
  - [Étape 8 : Expérimentations streaming de E1 à E8](#étape-8--expérimentations-streaming-de-e1-à-e8)
  - [Étape 9 : Tableau de bord Power BI](#étape-9--tableau-de-bord-power-bi)
  - [Étape 10 : API de scoring, tests et dérive des données](#étape-10--api-de-scoring-tests-et-dérive-des-données)
  - [Étape 11 : Déploiement sur Kubernetes avec minikube](#étape-11--déploiement-sur-kubernetes-avec-minikube)
  - [Étape 12 : Monitoring et alertes Slack](#étape-12--monitoring-et-alertes-slack)
  - [Étape 13 : CI/CD avec Jenkins](#étape-13--cicd-avec-jenkins)
- [Résultats des modèles](#résultats-des-modèles)
- [Démarrage rapide](#démarrage-rapide)
- [Commandes utiles](#commandes-utiles)
- [Structure du dépôt](#structure-du-dépôt)
- [Sécurité des secrets](#sécurité-des-secrets)
- [Équipe](#équipe)

## Objectif du projet

Construire un système complet de détection d'intrusions réseau capable de :

1. **apprendre** à reconnaître un trafic malveillant à partir du dataset CIC-IDS2017 (modèle binaire « attaque ou pas attaque », puis modèle multiclasse « quel type d'attaque ») ;
2. **prédire en temps réel** sur des flux réseau simulés et envoyés dans Kafka, avec Spark Structured Streaming ;
3. **garantir la fiabilité** du pipeline : pas de perte et pas de doublon, même après une panne (exactement-une-fois) ;
4. **être exploité** comme un vrai produit : API de scoring, tableau de bord, supervision avec alertes, déploiement Kubernetes et automatisation CI/CD.

Le projet couvre donc toute la chaîne MLOps : données versionnées, modèles suivis et enregistrés, streaming reproductible, qualité vérifiée, déploiement automatisé.

## Architecture globale

```mermaid
flowchart LR
    A["Dataset CIC-IDS2017<br/>8 fichiers CSV"] --> B["Nettoyage et préparation<br/>notebook"]
    B --> C["DVC + DagsHub<br/>versionnement des données"]
    B --> D["Entraînement<br/>LightGBM - XGBoost - Random Forest"]
    D --> E["MLflow<br/>suivi des essais + Model Registry<br/>alias champion"]
    E --> F["API de scoring"]
    subgraph S["Streaming temps réel"]
        P["Producer<br/>simulation de flux"] --> K["Kafka<br/>topic network-flows"]
        K --> SP["Spark Structured Streaming<br/>q1 scoring - q2 fenêtres - q3 sessions"]
        SP --> PG[("PostgreSQL<br/>flow_predictions - attack_windows - alerts")]
        SP --> T["Kafka<br/>topics predictions - windows - alerts - rejects"]
    end
    PG --> PB["Tableau de bord Power BI"]
    PG --> PR["Prometheus"] --> GR["Grafana"]
    PR --> AM["Alertmanager"] --> SL["Alertes Slack"]
    F --> K8["Kubernetes<br/>minikube"]
    JK["Jenkins<br/>pipeline ML + déploiement"] -.-> K8
    JK -.-> E
```

## Le projet, étape par étape

### Étape 1 : Mise en place de l'environnement

**Prérequis** : Git, Python 3, Docker Desktop et VS Code.

Le dépôt est cloné dans le dossier Documents puis ouvert avec VS Code. Un environnement virtuel isolé est créé à la racine du projet :

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

- `requirements.txt` enregistre la liste des bibliothèques Python nécessaires pour exécuter le projet.
- Les notebooks utilisent le kernel Python de `.venv`.
- Le `.venv` n'est **jamais partagé** : chaque collaborateur qui fait un `git pull` recrée son propre environnement puis installe les dépendances avec `pip install -r requirements.txt`.

Un fichier `.gitignore` est créé dès le début pour indiquer à Git les fichiers et dossiers qu'il ne doit pas suivre :

```gitignore
.venv/
.env
*.parquet
__pycache__/
```

| Ligne | Rôle |
|---|---|
| `.venv/` | ignorer l'environnement virtuel |
| `.env` | ignorer les variables confidentielles (tokens, mots de passe) |
| `*.parquet` | ignorer les fichiers de données |
| `__pycache__/` | ignorer les fichiers temporaires Python |

### Étape 2 : Versionnement du code avec Git et GitHub

Le code et les fichiers de configuration sont versionnés avec Git et hébergés sur GitHub. Le dépôt GitHub est la source de vérité du projet, et il est connecté à DagsHub pour que les données et les expériences MLflow soient visibles au même endroit.

Le workflow quotidien de chaque collaborateur :

```powershell
git pull origin main      # récupérer les mises à jour avant de travailler
# ... modifications ...
git add <fichiers>
git commit -m "message descriptif"
git push origin main
```

### Étape 3 : Versionnement des données avec DVC et DagsHub

Git versionne le code et la configuration ; **DVC versionne les données** (et peut versionner les modèles). DagsHub relie les deux et permet aux collaborateurs de suivre le projet au même endroit.

```powershell
dvc init
git add .dvc/config
git commit -m "initialisation de DVC"

# Remote DVC hébergé sur DagsHub (adresse publique)
dvc remote add origin https://dagshub.com/hanamezghani/mlops-network-intrusion-detection.dvc

# Identifiants stockés LOCALEMENT (option --local) : le token reste dans config.local,
# fichier ignoré par Git. Le fichier .dvc/config ne contient que l'adresse publique.
dvc remote modify origin --local auth basic
dvc remote modify origin --local user <utilisateur-dagshub>
dvc remote modify origin --local password <token-dagshub>
```

Versionner les données brutes :

```powershell
# Retirer au préalable data/raw/ du .gitignore, sinon dvc add refusera
dvc add data/raw          # crée data/raw.dvc + data/.gitignore, et ignore les données dans Git
git add data/raw.dvc data/.gitignore .dvc/config
git commit -m "données brutes versionnées avec DVC"
dvc push                  # envoie les vraies données vers le remote DagsHub
git push                  # envoie les métadonnées Git
```

Après chaque modification des données : `dvc add` → `git add` des fichiers `.dvc` → `git commit` → `dvc push` → `git push`. Pour récupérer tout le projet sur une nouvelle machine : `git pull` puis `dvc pull`.

### Étape 4 : Préparation des données

Un notebook (kernel `.venv`) charge, fusionne et nettoie les 8 fichiers CSV du dataset en 8 cellules :

1. **Chargement et fusion** des 8 fichiers en un seul jeu de données.
2. **Inspection des classes** : distribution du trafic (Benign, DDoS, PortScan, Bot...).
3. **Correction du label cassé** : les trois attaques web (Brute Force, XSS, SQL Injection) contiennent un caractère d'encodage cassé, remplacé par un tiret pour obtenir des noms propres.
4. **Valeurs `inf` et `NaN`** : recherche et traitement.
5. **Suppression des `NaN` et des doublons** : les `NaN` sont très peu nombreux face aux 2,3 millions de lignes, donc la suppression est le choix le plus simple ; les doublons sont retirés parce qu'un même flux présent en entraînement et en test fausserait les scores (« tricherie » involontaire).
6. **Création de la colonne `is_attack`** : cible binaire (0 = trafic normal, 1 = attaque).
7. **Graphique de distribution des classes** : preuve du fort déséquilibre entre trafic normal et attaques.
8. **Sauvegarde des données propres** au format Parquet dans `data/processed/`.

Le jeu nettoyé est ensuite versionné avec DVC :

```powershell
# Vérifier que data/processed/ n'est plus dans .gitignore, sinon dvc add refusera
dvc add data/processed
git add data/processed.dvc data/.gitignore
git commit -m "données nettoyées versionnées avec DVC"
dvc push
git push
```

### Étape 5 : Modélisation et suivi des essais avec MLflow

Deux problèmes d'apprentissage sont traités avec la même démarche :

- **Modèle binaire** (déjà décrit) : « attaque ou pas attaque ? » — cible `is_attack`, deux réponses possibles.
- **Modèle multiclasse** : « quel type d'attaque ? » — cible `Label` transformée en numéros, une dizaine de réponses possibles (Benign, DDoS, PortScan, Bot, FTP-Patator...). Trois adaptations : la cible change, les métriques sont adaptées à plusieurs classes, et les classes très rares (Heartbleed, Infiltration...) sont regroupées dans une classe `Rare_attack`, sinon la séparation train/validation/test échoue.

Le notebook de modélisation suit ce déroulé :

1. imports et connexion à MLflow ;
2. chargement des données et séparation des colonnes — **l'ordre exact des 77 colonnes est figé**, c'est la garantie que le streaming enverra au modèle les mêmes colonnes dans le même ordre ;
3. split train / validation / test ;
4. fonction d'entraînement qui enregistre chaque essai dans MLflow (réglages, métriques, graphiques, modèle) ;
5. entraînement des trois modèles : **LightGBM**, **XGBoost** et **Random Forest** ;
6. sélection du meilleur essai sur la validation ;
7. test final, effectué **une seule fois** sur le meilleur modèle ;
8. enregistrement du modèle dans le **Model Registry** avec l'alias `champion` — c'est ce modèle qui sera chargé plus tard par Spark et par l'API.

Pour le multiclasse :

- `f1_macro` : moyenne des F1 de chaque classe, toutes comptées à égalité, même les rares — c'est la métrique principale, car elle punit un modèle qui ignore les petites classes ;
- `f1_weighted` : pondérée par la taille des classes, plus flatteuse ;
- le **rapport par classe** montre quelles attaques sont bien ou mal détectées ;
- le fichier `label_classes.json` conserve le lien numéro ↔ nom de classe (par exemple `4 = DDoS`) pour le streaming.

**MLflow est le cahier de laboratoire** : chaque essai y est noté. **Le Model Registry est la vitrine du meilleur modèle.**

### Étape 6 : Infrastructure Docker avec Kafka, PostgreSQL et Spark

Le fichier `docker-compose.yml` définit tous les services du projet et leurs connexions : **Kafka** (transmission des données), **PostgreSQL** (base de données), **Spark** (traitement des données), puis plus tard la supervision (Prometheus, Grafana, Alertmanager) et Jenkins. L'image Spark est construite à partir d'un `Dockerfile` qui installe les dépendances listées dans `requirements-spark.txt` (`.dockerignore` exclut les fichiers inutiles).

```powershell
docker compose config     # valide et réaffiche la configuration sans erreur
docker compose up -d      # crée et démarre les conteneurs en arrière-plan
docker compose ps         # affiche les conteneurs démarrés et leur état
mkdir checkpoints, reports
```

Les topics Kafka sont créés par `scripts/start.ps1` :

| Topic | Partitions | Rôle |
|---|---|---|
| `network-flows` | 3 | flux réseau envoyés par le producteur |
| `predictions` | 3 | prédictions produites par la requête A |
| `alerts` | 1 | sessions suspectes de la requête C |
| `rejects` | 1 | messages invalides |

Le script `streaming/sql/init.sql` crée les tables PostgreSQL :

| Table | Contenu |
|---|---|
| `flow_predictions` | une ligne par flux prédit, clé primaire `flow_id` (écriture idempotente) |
| `flow_predictions_naive` | table naïve utilisée pour l'expérience E6 (doublons) |
| `attack_windows` | agrégats par fenêtre de temps (`window_start`, `n_flows`, `n_attacks`) |
| `alerts` | sessions fermées contenant au moins le seuil d'attaques |

### Étape 7 : Traitement temps réel avec Spark Structured Streaming

Le pipeline temps réel s'appuie sur les concepts clés de Spark Structured Streaming : **micro-batch, trigger, offset, checkpoint, event time, watermark, état, modes de sortie, idempotence, exactly-once**.

**Le producteur** (`streaming/producer.py`) lit le Parquet propre et envoie des flux vers le topic `network-flows`. La clé de chaque message est `source_id`, donc tous les flux d'un même hôte arrivent dans la même partition.

| Option | Rôle |
|---|---|
| `--max 3000` | nombre maximum de flux envoyés |
| `--rate 50` | vitesse d'envoi cible en messages par seconde |
| `--speedup 60` | accélère le temps simulé : 1 minute simulée = 1 seconde réelle |
| `--late 0.05` | 5 % de flux en retard : 80 % ont 30 à 90 s de retard, 20 % ont 5 à 10 min |

**Les trois requêtes de streaming :**

| Script | Requête | Rôle |
|---|---|---|
| `streaming/q1_scoring.py` | A | charge le modèle `champion` depuis MLflow, prédit chaque flux, écrit dans `flow_predictions` et publie dans le topic `predictions` |
| `streaming/q2_windows.py` | B | agrège les prédictions par fenêtre de temps (fixe ou glissante) avec watermark, écrit dans `attack_windows` |
| `streaming/q3_sessions.py` | C | construit des sessions d'inactivité ; une session fermée contenant au moins `--min-attacks` attaques devient une alerte dans `alerts` |

Réglages par défaut :

| Paramètre | Valeur | Option |
|---|---|---|
| Fenêtre fixe (requête B) | 60 s | `--window 60` |
| Fenêtre glissante | 300 s, glissement 60 s | `--window 300 --slide 60` |
| Watermark | 120 s | `--watermark 120` |
| Session (requête C) | 60 s d'inactivité | `--gap 60` |
| Trigger | 5 s | `--trigger 5` |
| Flux en retard (producteur) | 5 % | `--late 0.05` |

Chaque requête possède son checkpoint dans `checkpoints/<requete>_<tag>/` (dossiers `offsets`, `commits`, `state`, `metadata`). Le `--tag` permet de nommer chaque exécution et de séparer les expérimentations.

> **Exactly-once = source rejouable (Kafka) + checkpoint Spark + écriture idempotente (`ON CONFLICT DO NOTHING` sur `flow_id`).** Cette propriété est prouvée expérimentalement à l'étape 8.

### Étape 8 : Expérimentations streaming de E1 à E8

Une série d'expériences contrôlées a permis de valider chaque propriété du pipeline :

| Exp. | Thème | Ce que l'expérience montre |
|---|---|---|
| **E1** | Triggers (5 s / 30 s / `availableNow`) | Un trigger court donne beaucoup de petits batchs et des résultats plus frais ; un trigger long donne peu de batchs plus gros mais plus tardifs ; `availableNow` traite tout ce qui existe puis s'arrête (mode « job planifié »). Le premier batch est plus lent (chargement). |
| **E2** | Modes de sortie (`update` / `append` / `complete`) | Ce que le sink reçoit à chaque batch selon le mode : lignes mises à jour, nouvelles lignes, ou état complet. |
| **E3** | Types de fenêtres | Comparaison fenêtre fixe, fenêtre glissante et session ; chaque session fermée contenant au moins une attaque prédite devient une ligne d'alerte. |
| **E4** | Watermark | Le compromis latence/perte : en mode `update`, les fenêtres encore ouvertes sont aussi écrites, donc la différence entre le total produit et la somme des fenêtres donne les flux abandonnés par le watermark. |
| **E5** | Crash et reprise | Le checkpoint permet de reprendre une requête avec état sans rien perdre : après un `docker kill`, le `batchId` continue là où il s'était arrêté et l'état n'est pas remis à zéro. |
| **E6** | Doublons après panne | L'écriture **naïve** réinsère les lignes d'un batch rejoué après crash ; avec la clé primaire `flow_id` et `ON CONFLICT DO NOTHING`, la deuxième insertion est ignorée. C'est l'expérience centrale de la fiabilité. |
| **E7** | Performance | `spark.sql.shuffle.partitions` passé de 200 (défaut, beaucoup trop de petites tâches pour notre volume) à 8 ; effet de `maxOffsetsPerTrigger` (de petits lots ajoutent du surcoût, de très gros lots demandent trop de mémoire). Mesures via le CSV de monitoring et la Spark UI. |
| **E8** | Offsets et partitions | Le topic `network-flows` est découpé en 3 partitions avec leurs propres offsets ; grâce à la clé `source_id`, tous les flux d'un même hôte restent dans la même partition. |

Précision honnête issue de E6 : la requête A republie le batch rejoué dans le topic Kafka `predictions`, qui peut donc contenir des doublons ; l'absence de doublon est garantie **dans PostgreSQL**. C'est pour cela que la requête B dispose d'une option `--dedup`.

### Étape 9 : Tableau de bord Power BI

Power BI lit directement PostgreSQL (il ne fait que visualiser ce que le pipeline a déjà écrit). Cinq visuels sont construits :

1. **Trois cartes** : total de flux, attaques détectées, taux d'attaque ;
2. **Courbe** « Attaques par minute (temps simulé) » : axe X `attack_windows.window_start`, axe Y somme de `n_attacks` ;
3. **Histogramme** « Alertes par hôte source » : `alerts.source_id` vs nombre d'`alert_id` ;
4. **Tableau** des dernières alertes : `source_id`, `window_start`, `n_attacks`, trié par `window_start` décroissant ;
5. **Matrice** « Vrai type de trafic contre prédiction du modèle » : lignes `true_label`, colonnes `prediction`. Le trafic Benign tombe dans la colonne 0 et les attaques dans la colonne 1 : c'est la preuve visuelle que le modèle MLflow fonctionne dans le pipeline.

Fichiers livrés : `reports/dashbord_mlops.pbix` et les métriques `reports/metrics_q1_dash.csv`, `reports/metrics_q2_dash.csv`, `reports/metrics_q3_dash.csv`.

### Étape 10 : API de scoring, tests et dérive des données

- **API de scoring** : elle reçoit les caractéristiques d'un flux réseau (mêmes colonnes, même ordre que l'entraînement) et renvoie la prédiction du modèle `champion`. Répartition des rôles : l'API reçoit et répond, le modèle détecte les attaques, Prometheus surveille l'API.
- **Tests unitaires avec pytest** : vérification du comportement de l'API et du modèle.
- **Test de scénario (quality gate)** : le pipeline ne continue que si le scénario de qualité passe.
- **Deepchecks** : validation des données et du modèle dans un second environnement dédié.
- **Evidently** : détection de la dérive des données — un lot de données dérivé volontairement est fabriqué, puis la dérive est mesurée par rapport au lot de référence après validation.

### Étape 11 : Déploiement sur Kubernetes avec minikube

1. Création du cluster local avec **minikube** ;
2. déploiement de la supervision dans le cluster ;
3. construction de l'image de l'API puis **push sur Docker Hub** (le manifeste référence `image: <compte-dockerhub>/ids-api:latest` avec `imagePullPolicy: IfNotPresent`) ;
4. application des **manifestes** situés dans `k8s/api/` (deployment) ;
5. tests de l'API via l'IP du cluster (`minikube ip`).

### Étape 12 : Monitoring et alertes Slack

Trois outils complémentaires :

- **Prometheus** — le carnet de notes : toutes les 30 secondes, il lit `/metrics`, garde l'historique et évalue les règles d'alerte ;
- **Alertmanager** — le facteur : il reçoit les alertes actives, les regroupe et envoie le message Slack ;
- **Grafana** — le tableau de bord : il dessine les courbes à partir de Prometheus.

La chaîne d'alerte Slack est montée avec un canal `#ml-alerts` et une application **Incoming Webhooks** : l'URL du webhook est stockée dans `.env` (jamais commitée). Une alerte de test est déclenchée pour valider la chaîne complète : règle Prometheus → Alertmanager → Slack.

### Étape 13 : CI/CD avec Jenkins

**Jenkins** est le robot qui enchaîne les étapes sans intervention humaine : nouveau lot de données → validation → mesure de la dérive → ré-entraînement si besoin → comparaison au champion → tests → déploiement.

Le **champion** est le modèle actuellement en production ; le **challenger** est le nouveau candidat. Le challenger ne remplace le champion que s'il est meilleur.

Deux jobs Pipeline (« Pipeline script from SCM », branche `main`) :

| Job | Script Path | Rôle |
|---|---|---|
| `ids-ml-pipeline` | `jenkins/Jenkinsfile.ml.txt` | pipeline ML : validation du lot, mesure de la dérive, ré-entraînement, comparaison challenger/champion, tests |
| `ids-deploy-pipeline` | `jenkins/Jenkinsfile.deploy.txt` | construction et push de l'image sur Docker Hub, déploiement Kubernetes |

Les secrets utilisés par les pipelines sont enregistrés dans le magasin de credentials Jenkins avec ces identifiants exacts : `dagshub-token` (Secret text) et `dockerhub-credentials` (Username with password).

## Résultats des modèles

Comparaison des trois modèles sur le problème multiclasse (77 caractéristiques, 13 classes après regroupement des attaques rares) :

| Modèle | F1-macro | F1-weighted | Recall-macro | Temps d'entraînement |
|---|---|---|---|---|
| LightGBM | 18,14 % | 68,97 % | 42,28 % | 178,26 s |
| **XGBoost (champion)** | **87,39 %** | **99,81 %** | **92,05 %** | 580,29 s |
| Random Forest | 72,29 % | 99,18 % | 86,96 % | 14,43 s |

Lecture des résultats :

- **XGBoost** obtient les meilleurs scores globaux : il utilise les poids des classes pour donner plus d'importance aux attaques moins représentées, et combine des arbres successifs où chacun corrige les erreurs des précédents.
- **Random Forest** est le plus rapide à entraîner et constitue une bonne référence robuste, mais reste derrière en F1-macro.
- **LightGBM**, rapide sur les grands volumes, obtient ici un F1-macro faible : il a du mal à reconnaître toutes les classes d'attaques.
- Le `f1_macro` est retenu comme métrique principale parce qu'elle compte toutes les classes à égalité. Certaines attaques proches (Web Attack XSS et Brute Force, qui se ressemblent) restent plus difficilement séparables — le rapport par classe en témoigne.

## Démarrage rapide

Les commandes sont données pour **Windows / PowerShell**, l'environnement utilisé pour ce projet.

```powershell
# 1. Cloner le dépôt
git clone https://github.com/Hana11916/mlops-network-intrusion-detection.git
cd mlops-network-intrusion-detection

# 2. Environnement virtuel et dépendances
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt

# 3. Créer le fichier .env (jamais commité) avec :
#    - le token DagsHub (MLFLOW_TRACKING_URI / MLFLOW_TRACKING_PASSWORD)
#    - l'URL du webhook Slack
#    - les identifiants Docker Hub

# 4. Récupérer les données versionnées
dvc pull

# 5. Infrastructure : services, topics et tables à neuf
powershell -ExecutionPolicy Bypass -File scripts\reset.ps1

# 6. Lancer le pipeline temps réel (4 terminaux)
python streaming\producer.py --max 3000 --rate 50 --speedup 60
docker compose run --rm --name q1 spark python streaming/q1_scoring.py --tag demo
docker compose run --rm --name q2 spark python streaming/q2_windows.py --tag demo --mode update
docker compose run --rm --name q3 spark python streaming/q3_sessions.py --tag demo --gap 60 --min-attacks 3

# 7. Vérifier dans PostgreSQL : ni perte, ni doublon
docker compose exec postgres psql -U ids -d ids -c "SELECT count(*), count(DISTINCT flow_id) FROM flow_predictions;"
```

## Commandes utiles

```powershell
# Remise à zéro complète : Kafka + PostgreSQL, recréation des 4 topics et des 4 tables,
# effacement des anciens checkpoints
powershell -ExecutionPolicy Bypass -File scripts\reset.ps1

# Création des topics et démarrage
powershell -ExecutionPolicy Bypass -File scripts\start.ps1

# État des services et validation de la configuration
docker compose ps
docker compose config

# Fenêtres : taille, nombre et flux comptés
docker compose exec postgres psql -U ids -d ids -c "SELECT window_end - window_start AS taille, count(*) AS fenetres, sum(n_flows) AS flux_comptes FROM attack_windows GROUP BY 1 ORDER BY 1;"

# Alertes par hôte
docker compose exec postgres psql -U ids -d ids -c "SELECT source_id, count(*) FROM alerts GROUP BY 1 ORDER BY 2 DESC;"
```

**Lire le monitoring** : dans les CSV de `reports/` (par exemple `metrics_q1_<tag>.csv`), `inputRowsPerSecond` est la vitesse d'arrivée et `processedRowsPerSecond` la vitesse de traitement. Si la seconde reste plus petite que la première, le système ne suit plus et le retard grandit.

**Panne volontaire (expérience E6)** : `--crash-at-batch 2` tue le programme au batch 2, après l'écriture dans PostgreSQL mais avant la validation du batch. Au redémarrage avec le même `--tag`, le `batchId` continue (il ne repart pas à 0) et `stateRows` n'est pas à 0 : c'est la preuve du checkpoint.

## Structure du dépôt

Arborescence simplifiée (principaux fichiers) :

```text
mlops-network-intrusion-detection/
├── data/
│   ├── raw/                      # données brutes (versionnées par DVC)
│   └── processed/                # données nettoyées Parquet (versionnées par DVC)
├── streaming/
│   ├── producer.py               # simulation de flux vers Kafka
│   ├── q1_scoring.py             # requête A : scoring temps réel
│   ├── q2_windows.py             # requête B : fenêtres fixe / glissante
│   ├── q3_sessions.py            # requête C : sessions
│   ├── common.py                 # code partagé entre les requêtes
│   └── sql/init.sql              # création des tables PostgreSQL
├── scripts/
│   ├── start.ps1                 # création des topics + démarrage
│   └── reset.ps1                 # remise à zéro complète
├── jenkins/
│   ├── Jenkinsfile.ml.txt        # pipeline ML Jenkins
│   └── Jenkinsfile.deploy.txt    # pipeline de déploiement Jenkins
├── k8s/
│   └── api/deployment.yaml       # manifestes Kubernetes de l'API
├── reports/                      # dashbord_mlops.pbix, metrics_*.csv
├── checkpoints/                  # checkpoints Spark (un dossier par requête/tag)
├── docker-compose.yml            # Kafka, PostgreSQL, Spark, supervision, Jenkins
├── Dockerfile / .dockerignore    # image Spark (requirements-spark.txt)
├── requirements.txt              # dépendances Python
├── requirements-spark.txt        # dépendances Spark
├── .gitignore / data/.gitignore
└── .env                          # secrets — jamais commité
```

## Sécurité des secrets

- Tout secret vit dans le fichier `.env`, présent dans le `.gitignore` et **jamais commité** : token DagsHub, URL du webhook Slack, identifiants Docker Hub.
- Les identifiants DVC sont stockés avec l'option `--local` dans `config.local`, ignoré par Git ; le fichier `.dvc/config` ne contient que l'adresse publique du remote.
- Jenkins conserve les secrets dans son magasin de credentials (`dagshub-token`, `dockerhub-credentials`).
- Règle du projet : aucun token en clair dans le code, dans les logs, dans les captures ou dans ce README.

## Équipe

Projet réalisé en équipe de trois(Nesrine Gassara / Hana Mezghani / Amal Dammak / Classe 3IDSD ID )
