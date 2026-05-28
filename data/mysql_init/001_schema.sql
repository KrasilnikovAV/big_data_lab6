CREATE DATABASE IF NOT EXISTS big_data_lab6;
USE big_data_lab6;

CREATE TABLE IF NOT EXISTS product_nutrition (
  product_code VARCHAR(64),
  product_name VARCHAR(255),
  brands VARCHAR(255),
  energy_kcal_100g DOUBLE,
  fat_100g DOUBLE,
  carbohydrates_100g DOUBLE,
  sugars_100g DOUBLE,
  proteins_100g DOUBLE,
  salt_100g DOUBLE
);

CREATE TABLE IF NOT EXISTS kmeans_run_metrics (
  run_id VARCHAR(80) PRIMARY KEY,
  source_table VARCHAR(128) NOT NULL,
  k INT NOT NULL,
  seed INT NOT NULL,
  sample_fraction DOUBLE NOT NULL,
  rows_before_cleaning BIGINT NOT NULL,
  rows_after_cleaning BIGINT NOT NULL,
  rows_for_training BIGINT NOT NULL,
  silhouette DOUBLE NOT NULL,
  model_path VARCHAR(500) NOT NULL,
  created_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS kmeans_cluster_sizes (
  cluster_id INT NOT NULL,
  cluster_count BIGINT NOT NULL,
  run_id VARCHAR(80) NOT NULL,
  created_at TIMESTAMP NOT NULL,
  PRIMARY KEY (run_id, cluster_id)
);

CREATE TABLE IF NOT EXISTS kmeans_cluster_means (
  cluster_id INT NOT NULL,
  cluster_count BIGINT NOT NULL,
  avg_energy_kcal_100g DOUBLE,
  avg_fat_100g DOUBLE,
  avg_carbohydrates_100g DOUBLE,
  avg_sugars_100g DOUBLE,
  avg_proteins_100g DOUBLE,
  avg_salt_100g DOUBLE,
  run_id VARCHAR(80) NOT NULL,
  created_at TIMESTAMP NOT NULL,
  PRIMARY KEY (run_id, cluster_id)
);

CREATE TABLE IF NOT EXISTS kmeans_cluster_examples (
  cluster_id INT NOT NULL,
  product_name VARCHAR(255) NOT NULL,
  brands VARCHAR(255),
  energy_kcal_100g DOUBLE,
  fat_100g DOUBLE,
  carbohydrates_100g DOUBLE,
  sugars_100g DOUBLE,
  proteins_100g DOUBLE,
  salt_100g DOUBLE,
  example_rank INT NOT NULL,
  run_id VARCHAR(80) NOT NULL,
  created_at TIMESTAMP NOT NULL,
  PRIMARY KEY (run_id, cluster_id, example_rank)
);
