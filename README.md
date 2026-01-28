# 🔥 Spark Exercises

![Framework](https://img.shields.io/badge/Framework-Apache%20Spark-red)
![Status](https://img.shields.io/badge/Status-Education-green)

Ce dépôt regroupe une série d'exercices et de scripts destinés à l'apprentissage du traitement de données distribué avec **Apache Spark**. Il couvre les concepts fondamentaux du Big Data, de la manipulation des RDDs à l'utilisation de Spark SQL.

## ⚡ Objectifs

L'objectif est de manipuler des volumes de données importants (ou simulés) pour comprendre :
* Le fonctionnement du calcul distribué (Driver / Executors).
* La différence entre **Transformations** (lazy) et **Actions**.
* L'optimisation des jobs Spark.



## 📂 Contenu du Projet

Le projet explore les modules suivants :

### 1. RDD (Resilient Distributed Datasets)
Manipulation basique de la structure de données historique de Spark.
* `map`, `filter`, `flatMap`.
* `reduceByKey`, `groupByKey`.
* Exercice classique : **WordCount**.

### 2. DataFrames & Spark SQL
Manipulation de données structurées (similaire à Pandas ou SQL).
* Chargement de fichiers (CSV, JSON, Parquet).
* Agrégations, Jointures (Joins), Window Functions.
* Requêtes SQL natives sur des vues temporaires.

## 🛠 Technologies & Prérequis

* **Moteur** : Apache Spark
* **Langage** : Java.
* **Environnement** : VS Code.
* **Dépendances** :
    * Java (JDK 8 ou 11 requis par Spark)

## 🚀 Installation & Lancement

1.  **Compiler le projet :**
    ```bash
    sbt package
    ```
2.  **Soumettre le job :**
    ```bash
    spark-submit --class "MainClass" target/scala-2.12/mon-jar.jar
    ```
