from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import mlflow
import mlflow.sklearn
import pandas as pd
from dotenv import load_dotenv
from prefect import flow, get_run_logger, task
from prefect.context import get_run_context
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split

# Ruta relativa al proyecto (evita hardcodear rutas absolutas)
PROJECT_ROOT = Path(__file__).resolve().parent
EXPERIMENT_NAME = "AI_Automation_Pipeline"
REGISTERED_MODEL_NAME = "breast_cancer_rf_classifier"


def get_prefect_lineage_tags() -> dict[str, str]:
    """Extrae los IDs de ejecución de Prefect para vincularlos con MLflow."""
    tags: dict[str, str] = {}
    try:
        ctx = get_run_context()
        flow_run = getattr(ctx, "flow_run", None)
        if flow_run is not None:
            if getattr(flow_run, "id", None):
                tags["prefect_flow_run_id"] = str(flow_run.id)
            if getattr(flow_run, "deployment_id", None):
                tags["prefect_deployment_id"] = str(flow_run.deployment_id)
    except RuntimeError:
        # Fallback si se invoca fuera de un contexto activo de Prefect
        tags["prefect_flow_run_id"] = "local-no-context"
    return tags


@task(name="load_and_validate_dataset")
def load_dataset_task(dataset_path: Path, target_col: str) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info(f"Cargando dataset desde: {dataset_path}")

    if not dataset_path.exists():
        raise FileNotFoundError(f"No se encontró el dataset en {dataset_path}")

    df = pd.read_csv(dataset_path)
    if target_col not in df.columns:
        raise ValueError(f"Falta la columna target '{target_col}' en el dataset")

    # Limpieza mínima de nulos para mantener el pipeline determinista
    df = df.dropna().reset_index(drop=True)
    logger.info(f"Dataset listo: {df.shape[0]} filas, {df.shape[1]} columnas")
    return df


@task(name="train_and_evaluate_model")
def train_model_task(
    df: pd.DataFrame,
    target_col: str,
    test_size: float,
    n_estimators: int,
    max_depth: int | None,
    random_state: int,
) -> tuple[RandomForestClassifier, dict[str, float]]:
    logger = get_run_logger()
    logger.info("Iniciando división train/test y entrenamiento de RandomForest")

    X = df.drop(columns=[target_col])
    y = df[target_col]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=test_size, random_state=random_state, stratify=y
    )

    model = RandomForestClassifier(
        n_estimators=n_estimators,
        max_depth=max_depth,
        random_state=random_state,
        n_jobs=-1,
    )
    model.fit(X_train, y_train)

    preds = model.predict(X_test)
    metrics = {
        "accuracy": float(accuracy_score(y_test, preds)),
        "f1_weighted": float(f1_score(y_test, preds, average="weighted")),
    }
    logger.info(f"Métricas obtenidas: {metrics}")
    return model, metrics


@task(name="save_report_and_log_artifacts")
def persist_artifacts_task(
    model: RandomForestClassifier,
    metrics: dict[str, float],
    output_dir: Path,
) -> Path:
    logger = get_run_logger()
    output_dir.mkdir(parents=True, exist_ok=True)
    report_path = output_dir / "evaluation_report.json"

    report_path.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    logger.info(f"Reporte guardado en {report_path}")

    # Artefacto de evaluación (JSON/CSV/PNG) adjunto al run activo del Flow
    mlflow.log_artifact(str(report_path), artifact_path="reports")

    # Registro formal del modelo en MLflow Model Registry
    mlflow.sklearn.log_model(
        sk_model=model,
        name="model",
        registered_model_name=REGISTERED_MODEL_NAME,
        skops_trusted_types=["sklearn.tree._tree.Tree"],
    )
    logger.info(f"Modelo registrado en MLflow Registry como '{REGISTERED_MODEL_NAME}'")
    return report_path


@flow(name="traceable-ml-pipeline")
def pipeline_trazable(
    dataset_rel_path: str = "data/raw/breast_cancer.csv",
    target_col: str = "target",
    test_size: float = 0.2,
    n_estimators: int = 100,
    max_depth: int = 6,
    random_state: int = 42,
) -> dict[str, Any]:
    logger = get_run_logger()
    load_dotenv(PROJECT_ROOT / ".env", override=False)

    # URI leída desde entorno (nunca hardcodeada en el código)
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI")
    if not tracking_uri:
        raise RuntimeError(
            "Define MLFLOW_TRACKING_URI en el entorno o en .env antes de ejecutar."
        )

    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(EXPERIMENT_NAME)

    lineage_tags = get_prefect_lineage_tags()

    # Se abre UN solo run a nivel de @flow para evitar runs huérfanos por task
    with mlflow.start_run(run_name="prefect-ml-run") as run:
        # 1) Vincular linaje Prefect -> MLflow
        mlflow.set_tags(lineage_tags)

        # 2) Registrar hiperparámetros y configuración del Flow
        mlflow.log_params(
            {
                "dataset_rel_path": dataset_rel_path,
                "target_col": target_col,
                "test_size": test_size,
                "n_estimators": n_estimators,
                "max_depth": max_depth,
                "random_state": random_state,
            }
        )

        logger.info(
            f"Run MLflow iniciado: {run.info.run_id} | Tags: {lineage_tags}"
        )

        dataset_path = PROJECT_ROOT / dataset_rel_path
        df = load_dataset_task(dataset_path=dataset_path, target_col=target_col)
        model, metrics = train_model_task(
            df=df,
            target_col=target_col,
            test_size=test_size,
            n_estimators=n_estimators,
            max_depth=max_depth,
            random_state=random_state,
        )
        mlflow.log_metrics(metrics)

        report_path = persist_artifacts_task(
            model=model,
            metrics=metrics,
            output_dir=PROJECT_ROOT / "data" / "reports",
        )

        result = {
            "mlflow_run_id": run.info.run_id,
            "prefect_flow_run_id": lineage_tags.get("prefect_flow_run_id"),
            "metrics": metrics,
            "report_path": str(report_path),
        }
        logger.info(f"Pipeline trazable finalizado: {result}")
        return result


if __name__ == "__main__":
    pipeline_trazable()
