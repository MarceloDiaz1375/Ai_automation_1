# Motor de Ingesta Automatizada Asíncrona

Componente base de ingesta automatizada desarrollado en Python bajo principios de **Programación Orientada a Objetos (POO)**, ejecución concurrente con **`asyncio`** y tolerancia a fallos. Forma parte de la arquitectura inicial de automatización con IA y MLOps sobre un entorno reproducible con Docker y VS Code Dev Containers.

## Qué descarga y procesa el script

El pipeline consulta de forma paralela múltiples recursos expuestos por la API simulada local (`mock_api.py`):

- **`/posts/<id>`**: Descarga publicaciones en formato JSON (`id`, `userId`, `title`, `body`). Los identificadores del `1` al `100` devuelven `200 OK`, mientras que identificadores inexistentes (como `/posts/999`) devuelven `404 Not Found` para validar el manejo de **errores permanentes** sin interrumpir el resto del lote.
- **`/flaky/<id>`**: Simula fallos intermitentes de red devolviendo `503 Service Unavailable` en los primeros intentos para validar la detección de **errores transitorios** y la ejecución de reintentos asíncronos con espera exponencial (*backoff*).

Una vez recibidas las respuestas válidas, el módulo de parseo limpia espacios innecesarios, normaliza tipos de datos y añade metadatos de trazabilidad (`source_endpoint` e `ingested_at_utc`) antes de persistir el resultado temporal en `data/ingested_temp.json`.

## Arquitectura del proyecto

```text
.
├── .devcontainer/              # Configuración del Dev Container para VS Code
├── config/                     # Archivos de configuración del proyecto
├── data/
│   └── .gitkeep                # Mantiene la carpeta versionada (los datos temporales se ignoran)
├── notebooks/                  # Notebooks de exploración y pruebas
├── src/
│   ├── __init__.py
│   ├── check_env.py            # Script de verificación del entorno
│   ├── logger_config.py        # Logging estructurado (timestamp, nivel, origen y mensaje)
│   ├── ingestion/
│   │   ├── __init__.py
│   │   ├── client.py           # Clase DataCollector: sesión httpx.AsyncClient, timeouts y reintentos
│   │   ├── parser.py           # Clase DataParser: validación, limpieza y normalización desacoplada
│   │   └── storage.py          # Clase TempStorage: persistencia temporal en JSON dentro de data/
│   └── main.py                   # Orquestación asíncrona con asyncio.gather() y medición de tiempos
├── .dockerignore
├── .env.example                # Plantilla de variables de entorno requeridas
├── .gitignore
├── Dockerfile                  # Definición de la imagen Docker del entorno Python
├── mock_api.py                 # API local simulada con latencia y endpoints inestables
├── README.md                   # Documentación del proyecto
└── requirements.txt            # Dependencias del proyecto
```

## Requisitos e instalación

### 1. Configurar las variables de entorno

Antes de iniciar el contenedor o ejecutar el script, crea el archivo `.env` en la raíz a partir de `.env.example` (el archivo `.env` está excluido en `.gitignore` para evitar exponer credenciales):

```bash
cp .env.example .env
```

Variables principales utilizadas por el ingestor:
- `API_BASE_URL`: URL base de la API a consumir (por defecto `http://127.0.0.1:8000`).
- `API_TIMEOUT_SECONDS`: tiempo máximo de espera por solicitud en segundos (por defecto `5.0`).
- `MAX_RETRIES`: número máximo de reintentos ante errores transitorios o timeouts (por defecto `3`).

### 2. Levantar el entorno con Docker / Dev Container (recomendado)

El proyecto está preparado para ejecutarse dentro de un contenedor Docker reproducible:

- **Opción A — VS Code Dev Containers:**
  1. Asegúrate de tener **Docker Desktop** corriendo.
  2. Abre la carpeta del proyecto en VS Code, presiona `F1` (o `Ctrl + Shift + P`) y selecciona **`Dev Containers: Reopen in Container`**.
  3. El contenedor construirá la imagen definida en `Dockerfile` e instalará automáticamente las dependencias de `requirements.txt`.

- **Opción B — Entorno Python local (sin contenedor):**
  ```bash
  pip install -r requirements.txt
  ```

## Cómo ejecutarlo

1. **Levantar la API simulada en una terminal:**
   ```bash
   python mock_api.py
   ```
   El servidor quedará escuchando en `http://127.0.0.1:8000`.

2. **En una segunda terminal (dentro del mismo entorno/contenedor), ejecutar el motor de ingesta:**
   ```bash
   python -m src.main
   ```

3. **Verificar la ejecución y los resultados:**
   - En la consola se mostrarán los logs estructurados (`timestamp | NIVEL | módulo | mensaje`), evidenciando la ejecución concurrente con `asyncio.gather()`, los reintentos en `/flaky/<id>` y el manejo controlado de errores permanentes (`404`).
   - Los registros válidos y limpios se guardarán en `data/ingested_temp.json`.