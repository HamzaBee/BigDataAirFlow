# Projet Orchestration Big Data — Apache Airflow 

Ce dépôt contient les travaux pratiques d'orchestration de pipelines Big Data réalisés avec **Apache Airflow** et **Docker**. Ce TP a été conçu pour appréhender le rôle d'un orchestrateur dans une architecture de données moderne (Data Engineering).

**Réalisé par** : Hamza Benbrahim  
**Filière** : II-BDDC  
**Module** : Big Data  
**Outils** : Docker, Docker Compose, Apache Airflow (v2.8.1), PythonOperator  

---

## 📂 Structure du Projet

```text
BigData-airflow/
├── docker-compose.yml       # Configuration PostgreSQL, Webserver et Scheduler Airflow
├── reponses_comprehension.md# Réponses aux questions théoriques de l'atelier
├── reponses_comprehension.pdf# Version PDF des réponses aux questions
├── .gitignore               # Configuration d'exclusion Git (caches, logs, venv)
├── README.md                # Documentation principale du projet
├── dags/                    # Dossier contenant les définitions des DAGs Airflow
│   ├── mon_premier_dag.py
│   ├── pipeline_big_data_python.py
│   ├── pipeline_big_data_parallele.py
│   └── pipeline_inscription_etudiants.py
├── data/                    # Dossier monté pour les fichiers de données d'entrée/sortie
├── logs/                    # Logs d'exécution des tâches d'Airflow
├── plugins/                 # Plugins Airflow personnalisés (optionnel)
└── config/                  # Fichiers de configuration supplémentaires
```

---

## 🛠️ Prérequis

Avant de lancer le projet, assurez-vous d'avoir installé sur votre machine :
* [Docker Desktop](https://www.docker.com/products/docker-desktop/)
* [Docker Compose](https://docs.docker.com/compose/install/)

---

## 🚀 Guide de Démarrage Rapide

Suivez ces étapes pour lancer et tester les pipelines localement :

### 1. Initialiser la Base de Données Airflow
Exécutez la commande suivante pour initialiser les tables de métadonnées :
```bash
docker compose run airflow-webserver airflow db init
```

### 2. Créer l'Utilisateur Administrateur
Créez un compte administrateur pour vous connecter à l'interface Web d'Airflow :
```bash
docker compose run airflow-webserver airflow users create \
  --username airflow \
  --password airflow \
  --firstname Airflow \
  --lastname Admin \
  --role Admin \
  --email admin@airflow.local
```

### 3. Démarrer les Services
Lancez les conteneurs du Webserver, du Scheduler et de PostgreSQL en arrière-plan :
```bash
docker compose up -d
```

### 4. Accéder à l'Interface Web
Ouvrez votre navigateur et rendez-vous sur :  
👉 **[http://localhost:8080](http://localhost:8080)**  
* **Identifiant** : `airflow`  
* **Mot de passe** : `airflow`  

### 5. Arrêter le Projet
Pour stopper les services et libérer les ressources :
```bash
docker compose down
```

---

## ⚙️ Les Pipelines (DAGs) Implémentés

Le projet se compose de 4 pipelines distincts, chacun répondant à un objectif d'apprentissage précis :

### 1. Mon Premier DAG (`mon_premier_dag`)
* **But** : Prise en main d'Airflow et du `PythonOperator`.
* **Flux** : Linéaire simple (`debut >> traitement >> fin`).

### 2. Pipeline Big Data Python (`pipeline_big_data_python`)
* **But** : Simulation séquentielle d'un traitement ETL (Extraction, Transformation, Chargement) complet.
* **Particularités** :
  * Ingestion depuis une source simulée.
  * Stockage brut, validation de schéma, transformation (calcul du montant total), chargement analytique et génération d'un rapport textuel.
  * Planification programmée à `@daily`.
  * Gestion de la tolérance aux pannes (`retries = 2`, `retry_delay = 1 min`).

### 3. Pipeline Big Data Parallèle (`pipeline_big_data_parallele`)
* **But** : Orchestration de tâches asynchrones en parallèle.
* **Flux** : Losange / Fork-Join (`validation >> [traitement_par_ville, traitement_par_produit] >> rapport`). Les analyses de chiffre d'affaires par ville et par produit s'exécutent simultanément.

### 4. Mini-Projet : Inscription Étudiants (`pipeline_inscription_etudiants`)
* **But** : Cas d'usage réel d'une administration scolaire.
* **Flux** :
  * **Réception et Stockage** : Génération d'un fichier d'étudiants bruts.
  * **Validation & Nettoyage** : Nettoyage des chaînes de caractères, validation des moyennes (entre 0 et 20).
  * **Parallélisme** :
    * Tâche 1 : Affectation équilibrée des étudiants dans des groupes de TD (`Groupe_A` / `Groupe_B`).
    * Tâche 2 : Calcul de statistiques (moyenne générale, répartition par filière et par ville d'origine).
  * **Rapport Final** : Génération d'un fichier récapitulatif formaté : `data/rapport_inscriptions.txt`.

---

## 📝 Livrables Rendus

1. Code source des 4 DAGs Python (dossier `/dags`).
2. Fichier Docker Compose d'infrastructure (`docker-compose.yml`).
3. Réponses rédigées aux questions de compréhension (`reponses_comprehension.md` et sa version PDF).
4. Captures d'écran de l'interface Airflow validant les exécutions et logs :
   * `capture_liste_dags.png` : Liste des DAGs actifs et sains.
   * `capture_graph_view.png` : Vue graphique du pipeline des inscriptions.
   * `capture_graph_parallele.png` : Vue graphique du pipeline parallèle.
   * `capture_logs_task.png` : Logs d'exécution d'une tâche.
