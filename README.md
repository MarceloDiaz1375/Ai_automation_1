# Pipeline de Automatización con IA, Orquestación (Prefect 3.0) y Trazabilidad (MLflow)

Proyecto de ingeniería de datos y MLOps desarrollado en Python sobre un entorno reproducible con Docker y VS Code Dev Containers. Combina:

- **Ingesta asíncrona (POO + `asyncio`):** consulta concurrente a una API simulada local con manejo de reintentos y errores.
- **Orquestación con Prefect 3.0:** flujos y tareas con linaje explícito (`prefect_flow_run_id`).
- **Trazabilidad y registro con MLflow:** seguimiento de experimentos, parámetros, métricas, artefactos y Model Registry (`scikit-learn` / `RandomForestClassifier`).

## Componentes del proyecto

### 1. Motor de ingesta asíncrona (`src/main.py` + `mock_api.py`)
Consulta en paralelo endpoints expuestos por `mock_api.py`:
- **`/posts/<id>`:** descarga publicaciones JSON (`1`–`100` con `200 OK`; inexistentes como `/posts/999` con `404 Not Found` para validar errores permanentes sin cortar el lote).
- **`/flaky/<id>`:** simula fallos intermitentes (`503 Service Unavailable`) para probar reintentos asíncronos con *backoff*.
- Limpia, normaliza y agrega metadatos (`source_endpoint`, `ingested_at_utc`) antes de guardar en `data/ingested_temp.json` (y salidas en `data/processed/` según el flujo).

### 2. Pipeline ML trazable (`pipeline_trazable.py`)
Integra Prefect 3.0 y MLflow sobre un dataset supervisado local (`data/raw/breast_cancer.csv`, clasificación binaria: `0` = maligno, `1` = benigno):
- **Dataset de entrada:** si aún no tienes el archivo en `data/raw/breast_cancer.csv` (está ignorado por Git), genéralo antes de correr el pipeline con `python -c "from sklearn.datasets import load_breast_cancer; from pathlib import Path; Path('data/raw').mkdir(parents=True, exist_ok=True); load_breast_cancer(as_frame=True).frame.to_csv('data/raw/breast_cancer.csv', index=False)"`.
- Abre **un único** `mlflow.start_run()` a nivel de `@flow` para evitar *runs* huérfanos.
- Vincula el linaje mediante el tag `prefect_flow_run_id` obtenido del contexto de Prefect.
- Registra hiperparámetros (`dataset_rel_path`, `target_col`, `test_size`, `n_estimators`, `max_depth`, `random_state`), métricas (`accuracy`, `f1_weighted`), el reporte JSON en `data/reports/evaluation_report.json` y el modelo en el **Model Registry** (`breast_cancer_rf_classifier`).
- Incluye `skops_trusted_types=["sklearn.tree._tree.Tree"]` al registrar el modelo de `scikit-learn` para cumplir con la auditoría de serialización de MLflow.

> Nota de dominio: `breast_cancer.csv` es un dataset de referencia con fines académicos y de demostración de MLOps; no constituye un sistema de diagnóstico clínico.

## Arquitectura del proyecto

```text
.
├── .devcontainer/                  # Configuración del Dev Container para VS Code
├── config/                         # Archivos de configuración del proyecto
├── data/
│   ├── processed/                  # Salidas procesadas (ignoradas por Git)
│   ├── raw/                        # Datasets de entrada locales, p. ej. breast_cancer.csv (ignorados)
│   ├── reports/                    # Reportes generados, p. ej. evaluation_report.json (ignorados)
│   └── .gitkeep                    # Mantiene la carpeta versionada
├── mlartifacts/                    # Artefactos locales de MLflow (ignorado por Git)
├── notebooks/
│   └── .gitkeep                    # Notebooks de exploración y pruebas
├── src/
│   ├── flows/
│   │   └── ingestion_flow.py       # Flujo de Prefect para ingesta
│   ├── ingestion/
│   │   ├── __init__.py
│   │   ├── client.py               # DataCollector: httpx.AsyncClient, timeouts y reintentos
│   │   ├── parser.py               # DataParser: validación, limpieza y normalización
│   │   └── storage.py              # TempStorage: persistencia temporal en JSON
│   ├── __init__.py
│   ├── check_env.py                # Verificación del entorno
│   ├── logger_config.py            # Logging estructurado
│   └── main.py                     # Orquestación asíncrona con asyncio.gather()
├── .dockerignore
├── .env.example                    # Plantilla de variables de entorno (sin secretos)
├── .gitignore
├── Dockerfile                      # Imagen Docker del entorno Python
├── mlflow.db                       # Base SQLite local de MLflow (ignorada por Git)
├── mock_api.py                     # API local simulada con latencia y endpoints inestables
├── pipeline_trazable.py            # Pipeline Prefect 3.0 + MLflow (entrenamiento, métricas y Registry)
├── README.md                       # Documentación del proyecto
└── requirements.txt                # Dependencias principales del proyecto
```

## Requisitos e instalación

### 1. Variables de entorno
Crea tu `.env` a partir de la plantilla (nunca se sube a Git):

```bash
cp .env.example .env
```

Variables principales:
- **Ingesta:** `API_BASE_URL` (por defecto `http://127.0.0.1:8000`), `API_TIMEOUT_SECONDS` (`5.0`), `MAX_RETRIES` (`3`).
- **MLflow / Prefect:** `MLFLOW_TRACKING_URI` (por ejemplo `http://127.0.0.1:5001` en el entorno local si el puerto `5000` está ocupado) y `PREFECT_API_URL` (`http://127.0.0.1:4200/api`).

### 2. Entorno con Dev Container (recomendado)
1. Inicia **Docker Desktop**.
2. En VS Code, ejecuta **`Dev Containers: Reopen in Container`**.
3. Verifica/instala dependencias principales si hace falta:
   ```bash
   pip install -r requirements.txt
   ```

## Cómo ejecutarlo

### Opción A: Motor de ingesta asíncrona
1. Terminal 1 — API simulada:
   ```bash
   python mock_api.py
   ```
2. Terminal 2 — Ingesta:
   ```bash
   python -m src.main
   ```

### Opción B: Pipeline ML trazable (Prefect 3.0 + MLflow)
1. **Generar el dataset local** (solo la primera vez):
   ```bash
   python -c "from sklearn.datasets import load_breast_cancer; from pathlib import Path; Path('data/raw').mkdir(parents=True, exist_ok=True); load_breast_cancer(as_frame=True).frame.to_csv('data/raw/breast_cancer.csv', index=False)"
   ```
2. **Terminal 1 — Servidor de MLflow** (ajusta el puerto a `5001` si `5000` presenta conflictos en el Dev Container):
   ```bash
   mlflow server --host 127.0.0.1 --port 5001 --backend-store-uri sqlite:///mlflow.db --default-artifact-root ./mlartifacts
   ```
3. **Terminal 2 — Servidor de Prefect:**
   ```bash
   prefect server start
   ```
4. **Terminal 3 — Variables de entorno y ejecución del pipeline:**
   ```bash
   export MLFLOW_TRACKING_URI=[http://127.0.0.1:5001](http://127.0.0.1:5001)
   export PREFECT_API_URL=[http://127.0.0.1:4200/api](http://127.0.0.1:4200/api)
   python pipeline_trazable.py
   ```
5. **Verificación visual:**
   - **Prefect UI:** `http://127.0.0.1:4200` (revisar el *flow run* y su ID).
   - **MLflow UI:** `http://localhost:5001` (experimento `AI_Automation_Pipeline`, tag `prefect_flow_run_id`, métricas, `reports/evaluation_report.json` y modelo `breast_cancer_rf_classifier` en el Registry).
