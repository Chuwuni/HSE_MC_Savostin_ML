# big-data-ml-pipeline

> **Full-cycle ETL/ELT pipeline and ML models for predictive maintenance and production analysis**  
> Stack: Docker · PostgreSQL · MinIO · JupyterLab · Apache Superset · Apache Airflow

---

## 📋 Описание

Аналитический pipeline для нефтедобывающей компании:

```
PostgreSQL → ETL → MinIO (Parquet) → Jupyter (обработка/ML) → Витрины → Superset (BI)
                                                ↑
                                          Airflow (оркестрация)
```

**4 аналитических задания:**
| # | Задание | Ключевые технологии |
|---|---------|---------------------|
| 1 | Аналитика добычи нефти | Pandas, агрегации, витрины, Superset |
| 2 | Прогноз дебита (ML) | LinearRegression, RandomForest, MAE/RMSE |
| 3 | Аномалии и отказ насосов | Z-score, Isolation Forest, risk score |
| 4 | Логистика и поставки | KPI, delay analysis, GradientBoosting |

**Дополнительные задания:**
- ✅ Apache Airflow — оркестрация pipeline
- ✅ Инкрементальная загрузка (watermarks)
- ✅ Data Quality проверки (NULL%, outliers, duplicates, value ranges)
- ✅ Аналитические витрины: `mart_production`, `mart_failures`, `mart_logistics`
- ✅ Партиционирование Parquet по датам в MinIO

---

## 🖼️ Скриншоты

### Инфраструктура

**Все контейнеры запущены:**
![Docker containers](screenshots/01_docker_containers.png)

**Airflow DAG список:**
![Airflow DAGs](screenshots/02_airflow_dag_list.png)

**Airflow pipeline — все таски выполнены успешно:**
![Airflow success](screenshots/03_airflow_dag_success.png)

---

### Задание 1: Аналитика добычи

**Загрузка данных (5 скважин, 150 строк production):**
![Data loaded](screenshots/04_nb1_data_loaded.png)

**KPI по скважинам — добыча и % простоя:**
![Well KPI](screenshots/05_nb1_well_kpi.png)

**Выгрузка в MinIO с партиционированием по датам:**
![MinIO upload](screenshots/06_nb1_minio_upload.png)

**Line chart: суммарная добыча по дням:**
![Line chart total](screenshots/07_nb1_line_chart.png)

**Line chart: добыча по скважинам:**
![Line chart by wells](screenshots/08_nb1_line_by_wells.png)

**Bar chart: рейтинг скважин + % простоя:**
![Bar chart](screenshots/09_nb1_bar_wells.png)

**Heatmap (давление × температура → дебит) + корреляционная матрица:**
![Heatmap](screenshots/10_nb1_heatmap.png)

**Ключевые выводы:**
![Conclusions](screenshots/11_nb1_conclusions.png)

---

### Задание 2: Прогноз дебита (ML)

**Метрики моделей (Linear Regression победила с R²=0.999):**
![ML metrics](screenshots/12_nb2_ml_metrics.png)

---

### Задание 3: Аномалии и отказ оборудования

**Risk Score по насосам + ROC AUC=1.0:**
![Risk score](screenshots/13_nb3_risk_score.png)

---

### Задание 4: Логистика и поставки

**Анализ задержек по погоде и KPI водителей:**
![Weather and driver KPI](screenshots/19_nb4_weather_driver_kpi.png)

**Дашборд: задержки, Cost vs Distance, KPI водителей, Heatmap погода × продукт:**
![Logistics dashboard](screenshots/20_nb4_logistics_dashboard.png)

**ML: классификация задержек (Gradient Boosting, CV Accuracy=0.70):**
![ML classification](screenshots/21_nb4_ml_classification.png)

**Выгрузка deliveries в MinIO с партиционированием по датам:**
![MinIO deliveries](screenshots/22_nb4_minio_upload.png)

---

### Superset Дашборды

**Полный дашборд Oil Analytics Dashboard (все 10 чартов):**
![Full dashboard](screenshots/14_superset_dashboard_full.png)

**Задание 1: Line chart + Bar chart + Heatmap:**
![Task 1 charts](screenshots/15_superset_task1.png)

**Задание 2: Actual vs Predicted + Ошибка модели:**
![Task 2 charts](screenshots/16_superset_task2.png)

**Задание 3: Рост вибрации перед отказом:**
![Task 3 charts](screenshots/17_superset_task3.png)

**Задание 4: Delay vs Weather + Cost vs Distance:**
![Task 4 charts](screenshots/18_superset_task4.png)

---

## 🏗️ Структура проекта

```
big-data-ml-pipeline/
├── docker-compose.yml          # Все сервисы
├── .env                        # Переменные окружения
├── sql/
│   └── init/
│       ├── 00_create_databases.sql  # Создание БД
│       ├── 01_ddl.sql               # DDL всех таблиц + витрины
│       └── 02_seed.sql              # Начальные данные
├── etl/
│   ├── extract_to_minio.py     # Полная выгрузка → MinIO
│   ├── incremental_load.py     # Инкрементальная загрузка
│   └── requirements.txt
├── data_quality/
│   └── data_quality.py         # DQ проверки
├── airflow/
│   └── dags/
│       └── etl_pipeline_dag.py # Airflow DAG
├── notebooks/
│   ├── 01_production_analytics.ipynb  # Задание 1
│   ├── 02_ml_flow_prediction.ipynb    # Задание 2
│   ├── 03_anomaly_detection.ipynb     # Задание 3
│   └── 04_logistics_analysis.ipynb    # Задание 4
├── screenshots/                # Скриншоты результатов
└── superset/
    └── superset_config.py
```

---

## 🚀 Быстрый старт

### 1. Клонируем репозиторий

```bash
git clone https://github.com/<your-user>/big-data-ml-pipeline.git
cd big-data-ml-pipeline
```

### 2. Запускаем инфраструктуру

```bash
docker compose up -d
docker compose ps   # ждём healthy/running для всех сервисов
```

### 3. Доступ к сервисам

| Сервис | URL | Логин/Пароль |
|--------|-----|--------------|
| **JupyterLab** | http://localhost:8888 | Token: `oiltoken` |
| **MinIO Console** | http://localhost:9001 | `minioadmin` / `minioadmin` |
| **Apache Superset** | http://localhost:8088 | `admin` / `admin` |
| **Airflow** | http://localhost:8080 | `admin` / `admin` |
| **PostgreSQL** | `localhost:5432` | `postgres` / `postgres` |

### 4. Запуск ноутбуков

Откройте JupyterLab → папка `notebooks/` → запускай по порядку от `01` до `04`.

### 5. Superset дашборды

```
Settings → Database Connections → + Database → PostgreSQL
URI: postgresql+psycopg2://postgres:postgres@postgres:5432/oildb
```

### 6. Airflow DAG

```
http://localhost:8080 → oil_etl_pipeline → Toggle ON → ▶ Trigger
```

---

## 🔄 ETL: ручной запуск

```bash
# Полная выгрузка всех таблиц в MinIO
docker exec oil_jupyter bash -c \
  "cd /home/jovyan/work/etl && python extract_to_minio.py --format parquet"

# Инкрементальная загрузка
docker exec oil_jupyter bash -c \
  "cd /home/jovyan/work/etl && python incremental_load.py"
```

---

## 🗃️ Схема данных

```
wells ──────┬── production         (ежедневная добыча)
            ├── well_telemetry     (почасовая телеметрия)
            ├── well_targets       (целевые значения для ML)
            └── pumps ─────────── pump_sensors   (данные датчиков)
                                └── pump_failures (отказы)

drivers ────┬── deliveries         (поставки)
vehicles ───┘

Витрины:
  mart_production   (аналитика добычи)
  mart_failures     (аномалии и риск-скор)
  mart_logistics    (логистика)

Служебные:
  etl_watermarks    (инкрементальная загрузка)
```

---

## 📈 Результаты ML

| Модель | MAE | RMSE | R² | CV R² |
|--------|-----|------|----|-------|
| **Linear Regression** | **0.307** | **0.379** | **0.9991** | **0.9523** |
| Ridge Regression | 0.336 | 0.443 | 0.9987 | 0.8796 |
| Random Forest | 0.304 | 0.422 | 0.9988 | 0.9273 |
| Gradient Boosting | 0.291 | 0.421 | 0.9988 | 0.9277 |

*Features: pressure, temperature, downtime_hours, pressure_delta, well_id (one-hot)*

---

## 🔧 Требования

- Docker Desktop ≥ 4.x / Docker Engine + Compose V2
- RAM: минимум 8 ГБ (рекомендуется 12+)
- Свободное место: ~5 ГБ

---

## 📁 Данные

Источник: предоставленные SQL-скрипты (5 скважин, октябрь 2025):
- `wells` — 5 скважин (Khanty-Mansi, Yamalo-Nenets, Tomsk)
- `production` — 150 записей (30 дней × 5 скважин)
- `well_telemetry` — 48 записей почасовой телеметрии
- `pump_sensors` — 72 записи по 3 насосам (нарастающий тренд перед отказом)
- `deliveries` — 30 поставок, 5 водителей
