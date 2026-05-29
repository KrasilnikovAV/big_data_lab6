# Отчет

## Задача

Реализовать обмен данными между моделью и источником данных по варианту
MySQL: при каждом запуске модель выгружает исходные данные из MySQL, после
обучения сразу загружает результаты обратно в MySQL.

Репозиторий: https://github.com/KrasilnikovAV/big_data_lab6.git

## Среда

- Python 3
- Apache Spark / PySpark
- MySQL 8.4
- Docker Compose
- Режим Spark: `local[*]`

## Источник данных

Источник данных - таблица MySQL `product_nutrition`.

Формат строки:

```text
product_code VARCHAR(64)
product_name VARCHAR(255)
brands VARCHAR(255)
energy_kcal_100g DOUBLE
fat_100g DOUBLE
carbohydrates_100g DOUBLE
sugars_100g DOUBLE
proteins_100g DOUBLE
salt_100g DOUBLE
```

В репозитории добавлен файл `data/mysql_init/001_schema.sql`, который создает
базу `big_data_lab6`, исходную таблицу и итоговую таблицу кластеров. Подготовленный
датасет `data/sample_openfoodfacts.csv` содержит 10 000 строк и загружается в
MySQL отдельным Spark-загрузчиком `src/load_openfoodfacts_to_mysql.py`.

## Структура кода

- `src/kmeans_mysql.py` - точка входа для `spark-submit`.
- `src/load_openfoodfacts_to_mysql.py` - точка входа загрузчика датасета.
- `src/sql/mysql.py` - MySQL/JDBC подключение, чтение и запись таблиц.
- `src/spark_jobs/kmeans.py` - класс `KMeansJob`: очистка данных,
  обучение, метрики, локальные артефакты и запись результатов.
- `src/spark_jobs/openfoodfacts_loader.py` - импорт OpenFoodFacts CSV в MySQL.

## Протокол взаимодействия

Используется JDBC поверх TCP.

1. Контейнер `mysql-loader` загружает все 10 000 строк датасета в таблицу
   `product_nutrition`.
2. Контейнер модели получает параметры подключения через переменные окружения:
   `MYSQL_URL`, `MYSQL_USER`, `MYSQL_PASSWORD`, `MYSQL_SOURCE_TABLE`.
3. Spark читает исходную таблицу командой `spark.read.format("jdbc")`.
4. После обучения Spark пишет результаты через `DataFrame.write.format("jdbc")`
   в режиме `append` в таблицу `kmeans_clusters`.
5. Каждый запуск получает отдельный `run_id`; итоговая таблица содержит
   `run_id` и `created_at`.

## Модель

Используется Spark ML `KMeans`.

Признаки:

- `energy_kcal_100g`
- `fat_100g`
- `carbohydrates_100g`
- `sugars_100g`
- `proteins_100g`
- `salt_100g`

Предобработка:

- чтение данных из MySQL;
- приведение признаков к `double`;
- удаление строк с пропусками;
- фильтрация физически некорректных значений;
- масштабирование признаков через `StandardScaler`.

## Таблицы результатов

- `kmeans_clusters` - по одной строке на кластер; содержит размер кластера,
  средние значения признаков и метаданные запуска (`run_id`, `k`, `seed`,
  `rows_before_cleaning`, `rows_after_cleaning`, `rows_for_training`,
  `silhouette`, `model_path`, `created_at`).

## Запуск

```bash
docker compose build
docker compose run --rm kmeans
```

Сервис `kmeans` зависит от `mysql-loader`, поэтому загрузка полного датасета в
MySQL выполняется перед обучением.

Проверка загрузки датасета:

```bash
docker compose exec mysql mysql -ulab6 -plab6 big_data_lab6 \
  -e "SELECT COUNT(*) FROM product_nutrition;"
```

Проверка результата в MySQL:

```bash
docker compose exec mysql mysql -ulab6 -plab6 big_data_lab6 \
  -e "SELECT run_id, cluster_id, cluster_count, silhouette, created_at FROM kmeans_clusters;"
```

## Результат

Контрольный запуск:

- строк в MySQL после загрузки: 10 000;
- строк после очистки для обучения: 1 643;
- кластеров: 5;
- silhouette score: 0.4660.

Выполнены требования лабораторной работы:

- весь подготовленный датасет хранится в MySQL;
- выгрузка исходных данных из MySQL выполняется при каждом запуске модели;
- загрузка результатов выполняется сразу после обучения;
- протокол взаимодействия описан как JDBC-маршрут Spark <-> MySQL;
- формат хранения данных задан SQL-схемой;
- запуск упакован в Docker Compose;
- zip-дистрибутив собирается командой `./build_distribution.sh`.
