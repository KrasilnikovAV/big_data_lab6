# Big Data Lab 6: Spark KMeans + MySQL

Проект для лабораторной работы 6: модель каждый запуск забирает исходные
данные из MySQL по JDBC, обучает KMeans в Spark ML и сразу записывает результаты
обратно в MySQL.

Репозиторий: https://github.com/KrasilnikovAV/big_data_lab6.git

## Состав

- `src/kmeans_mysql.py` - обучение модели и обмен данными с MySQL.
- `src/spark_config.py` - общая конфигурация SparkSession и дефолтные лимиты ресурсов.
- `src/spark_jobs/` - Spark-логика загрузки датасета и обучения KMeans.
- `src/sql/` - MySQL/JDBC подключение и операции чтения/записи.
- `src/wordcount.py` - короткая проверка запуска Spark.
- `data/data_for_wordcount.txt` - входной текст для `src/wordcount.py`.
- `data/sample_openfoodfacts.csv` - подготовленный датасет OpenFoodFacts на 10 000 строк.
- `data/mysql_init/001_schema.sql` - схема MySQL и таблицы результатов.
- `src/load_openfoodfacts_to_mysql.py` - загрузка всего датасета в MySQL.
- `Dockerfile`, `docker-compose.yml` - Spark-приложение и MySQL в контейнерах.
- `report.md` - отчет о проделанной работе.
- `build_distribution.sh` - сборка zip-дистрибутива.

## Протокол взаимодействия

Схема работы: `модель -> MySQL -> модель -> MySQL`.

1. При старте модель открывает JDBC-подключение к MySQL.
2. Исходные данные выгружаются из таблицы `product_nutrition`.
3. Spark очищает данные, обучает KMeans и формирует метрики.
4. После завершения обучения результаты загружаются в MySQL в таблицу
   `kmeans_clusters`, где каждая строка описывает один кластер и содержит
   статистики запуска.

Параметры подключения задаются переменными окружения или CLI-аргументами:

```text
MYSQL_URL
MYSQL_USER
MYSQL_PASSWORD
MYSQL_SOURCE_TABLE
MYSQL_RESULTS_TABLE
KMEANS_K
OUTPUT_DIR
```

## Формат хранения данных

Исходная таблица `product_nutrition` хранит весь подготовленный датасет:
10 000 строк OpenFoodFacts. CSV используется только для первичной загрузки
MySQL, модель его напрямую не читает.

Формат строки:

```text
product_code, product_name, brands,
energy_kcal_100g, fat_100g, carbohydrates_100g,
sugars_100g, proteins_100g, salt_100g
```

В базе используются только 2 таблицы: `product_nutrition` и `kmeans_clusters`.
Результаты помечаются `run_id` и `created_at`, поэтому несколько запусков можно
хранить в одной итоговой таблице без перезаписи истории.

## Запуск в Docker

```bash
docker compose build
docker compose run --rm kmeans
```

`kmeans` зависит от `mysql-loader`, поэтому перед обучением Compose сначала
загружает все 10 000 строк датасета в MySQL.

Проверить таблицы результатов:

```bash
docker compose exec mysql mysql -ulab6 -plab6 big_data_lab6 \
  -e "SELECT run_id, cluster_id, cluster_count, silhouette FROM kmeans_clusters ORDER BY created_at DESC, cluster_id LIMIT 10;"
```

Проверить, что в MySQL загружен весь датасет:

```bash
docker compose exec mysql mysql -ulab6 -plab6 big_data_lab6 \
  -e "SELECT COUNT(*) FROM product_nutrition;"
```

Принудительно перезагрузить исходную таблицу без обучения:

```bash
docker compose run --rm mysql-loader
```

Проверка Spark WordCount:

```bash
docker compose run --rm wordcount
```

## Локальный запуск

Для локального запуска нужен Python 3.10+, Java 17+, PySpark и MySQL Connector/J.
Проще использовать Docker, но локально команда выглядит так:

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt

spark-submit \
  --jars /path/to/mysql-connector-j.jar \
  src/kmeans_mysql.py \
  --mysql-url "jdbc:mysql://localhost:3306/big_data_lab6?allowPublicKeyRetrieval=true&useSSL=false" \
  --mysql-user lab6 \
  --mysql-password lab6
```

Базовые настройки Spark вынесены в `src/spark_config.py`. По умолчанию проект
использует умеренные ресурсы: `local[2]`, `1g` для driver/executor,
`spark.executor.cores=1`, `spark.sql.shuffle.partitions=4`.

## Сборка дистрибутива

```bash
./build_distribution.sh
```

Готовый архив создается в каталоге `dist/`:

```text
dist/big_data_lab6_mysql_kmeans.zip
```
