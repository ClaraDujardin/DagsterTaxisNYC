# TP Note Clara - Analyse des Données de Taxis NYC avec Dagster

Ce projet universitaire présente une implémentation complète d'un pipeline de données ETL (Extract, Transform, Load) utilisant Dagster pour analyser les données de trajets de taxis à New York City. Le projet démontre l'utilisation des Software-Defined Assets, des partitions temporelles, et des orchestrations automatisées.

## Vue d'ensemble du projet

Le pipeline traite les données ouvertes de la ville de New York concernant les trajets de taxis jaunes. Il effectue les opérations suivantes :

1. **Extraction** : Téléchargement automatique des fichiers de données de trajets depuis NYC Open Data
2. **Transformation** : Chargement des données dans une base DuckDB et calcul de statistiques
3. **Visualisation** : Génération de cartes choroplèthes montrant la distribution des trajets par zone

Le projet utilise des partitions mensuelles et hebdomadaires pour traiter les données de manière incrémentale et organisée.

## Architecture du projet

```
dagster_university/
├── .env                           # Variables d'environnement
├── .gitignore                     # Fichiers à ignorer par Git
├── pyproject.toml                 # Configuration du projet Python
├── README.md                      # Ce fichier
├── assets/
│   └── asset_graph.png           # Graphe des assets généré par Dagster
├── data/
│   ├── github_star_count.csv     # Données GitHub (hérité du template)
│   ├── pypi_downloads.csv        # Données PyPI (hérité du template)
│   └── steampipe_github.sql      # Requête SQL (hérité du template)
└── dagster_university/           # Code source principal
    ├── __init__.py               # Définitions principales du projet
    ├── assets/                   # Définition des assets de données
    │   ├── __init__.py
    │   ├── constants.py          # Constantes et chemins de fichiers
    │   ├── metrics.py            # Assets de métriques et visualisations
    │   └── trips.py              # Assets de données de trajets
    ├── data/                     # Données locales (vide initialement)
    ├── jobs/                     # Définitions des jobs Dagster
    │   └── __init__.py
    ├── partitions/               # Définitions des partitions temporelles
    │   └── __init__.py
    ├── resources/                # Ressources partagées (base de données)
    │   └── __init__.py
    ├── schedules/                # Planifications automatiques
    │   └── __init__.py
    └── sensors/                  # Capteurs (non utilisés dans ce TP)
        └── __init__.py
```

## Composants principaux

### Assets

#### Données de trajets (`trips.py`)
- **`taxi_trips_file`** : Télécharge les fichiers Parquet mensuels des trajets de taxis depuis NYC Open Data
- **`taxi_zones_file`** : Télécharge le fichier CSV des zones de taxi de NYC
- **`taxi_trips`** : Charge les données de trajets dans la base DuckDB

#### Métriques et visualisations (`metrics.py`)
- **`manhattan_stats`** : Calcule les statistiques de trajets par zone à Manhattan et sauvegarde en GeoJSON
- **`manhattan_map`** : Génère une carte choroplèthe interactive montrant la distribution des trajets

### Jobs

- **`trip_update_job`** : Job de mise à jour mensuelle des données de trajets
- **`weekly_update_job`** : Job de mise à jour hebdomadaire des métriques

### Schedules

- **`trip_update_schedule`** : Exécution automatique le 5 de chaque mois à minuit
- **`weekly_update_schedule`** : Exécution automatique chaque lundi à minuit

### Partitions

- **Partitions mensuelles** : De janvier 2023 à avril 2023
- **Partitions hebdomadaires** : De janvier 2023 à avril 2023

### Ressources

- **`database_resource`** : Instance DuckDB configurée via variable d'environnement

## Prérequis

### Environnement Python

- Python 3.8+
- pip pour l'installation des dépendances

### Dépendances

Le projet utilise les bibliothèques suivantes :
- `dagster` : Framework d'orchestration de données
- `dagster-duckdb` : Intégration DuckDB pour Dagster
- `requests` : Téléchargement des fichiers de données
- `geopandas` : Manipulation de données géospatiales
- `matplotlib` : Génération de graphiques
- `pandas` : Manipulation de données

## Installation et configuration

### 1. Clonage et installation

```bash
# Installation en mode développement
pip install -e .
```

### 2. Variables d'environnement

Créer un fichier `.env` à la racine du projet :

```env
DUCKDB_DATABASE=C:\Users\clara\Desktop\SUPINFO\Pg4\Sem2\4DATA\J3\TpNoteClara\dagster_university\dagster_university\data\staging\data.duckdb
```

### 3. Structure des données

Le projet s'attend à la structure de dossiers suivante dans `dagster_university/data/` :
- `raw/` : Données brutes téléchargées
- `staging/` : Données transformées intermédiaires
- `outputs/` : Résultats finaux (cartes, rapports)

## Utilisation

### Lancement du serveur de développement

```bash
dagster dev
```

Cela démarre l'interface web de Dagster sur `http://localhost:3000`

### Exécution manuelle des assets

Via l'interface web :
1. Accéder à l'onglet "Assets"
2. Sélectionner les assets à exécuter
3. Cliquer sur "Materialize"

### Exécution programmée

Les jobs s'exécutent automatiquement selon les schedules définis :
- Mise à jour mensuelle : 5 de chaque mois
- Mise à jour hebdomadaire : Chaque lundi

## Données traitées

### Source des données

- **Trajets de taxis** : [NYC Open Data](https://d37ci6vzurychx.cloudfront.net/trip-data/)
- **Zones de taxi** : Shapefiles des boroughs de NYC

### Période couverte

Janvier 2023 - Mars 2023 (4 mois de données)

### Métriques calculées

- Nombre de trajets par zone de taxi à Manhattan
- Statistiques géospatiales des zones de départ/arrivée
- Visualisations cartographiques

## Fonctionnalités avancées

### Partitions temporelles

Le projet utilise des partitions pour traiter les données de manière incrémentale :
- Chaque mois de données est traité séparément
- Possibilité de rejouer uniquement certaines périodes
- Optimisation des performances et de la gestion des ressources

### Software-Defined Assets

- Définition déclarative des dépendances entre assets
- Rejouabilité automatique en cas d'échec
- Traçabilité complète des transformations de données

### Intégration DuckDB

- Base de données analytique embarquée
- Requêtes SQL pour les transformations complexes
- Performance optimisée pour les workloads analytiques

## Développement et extension

### Ajout de nouveaux assets

1. Créer un nouveau fichier dans `dagster_university/assets/`
2. Définir les fonctions avec le décorateur `@asset`
3. Spécifier les dépendances avec le paramètre `deps`

### Modification des partitions

Ajuster les dates dans `dagster_university/assets/constants.py` :
```python
START_DATE = "2023-01-01"
END_DATE = "2023-04-01"
```

### Personnalisation des visualisations

Modifier `dagster_university/assets/metrics.py` pour :
- Changer les couleurs de la carte
- Ajouter de nouvelles métriques
- Générer différents types de graphiques

## Dépannage

### Erreurs communes

1. **"unknown location"** : Vérifier que `__init__.py` existe dans tous les packages
2. **Erreur de configuration** : Vérifier les variables d'environnement dans `.env`
3. **Données manquantes** : S'assurer que les URLs de téléchargement sont accessibles

### Nettoyage des caches

```powershell
Get-ChildItem -Path . -Directory -Recurse -Filter __pycache__ | Remove-Item -Recurse -Force
```

## Structure pédagogique

Ce TP couvre les concepts suivants :
- Orchestration de pipelines de données avec Dagster
- Utilisation des Software-Defined Assets
- Gestion des partitions temporelles
- Intégration de bases de données (DuckDB)
- Génération de visualisations géospatiales
- Programmation d'exécutions automatisées

## Auteur

Clara DUJARDIN- TP Note SUPINFO 4DATA J3
