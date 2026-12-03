# Guía — Fases 3 y 4: churn y Databricks AutoML

## Archivos

- Notebook a importar/ejecutar: [`fases3_4_churn_automl.ipynb`](./fases3_4_churn_automl.ipynb).
- Código PySpark: `src/ml_churn_model.py`.
- Este Markdown es la guía; no se carga como dataset de AutoML.

## Qué se corrige respecto al primer modelo

El primer dataset `ML_DATASET_AUDIENCIA` define `churn` como `recency > 90` para una única fecha. Si se usa esa misma `recency` para entrenar un clasificador del mismo churn, la respuesta queda prácticamente escrita dentro de una feature. Eso produce métricas engañosas y no demuestra que podamos anticipar la inactividad.

El notebook nuevo genera observaciones temporales por usuario:

- **Ventana de observación:** 180 días antes de cada `snapshot_date`.
- **Variables RFA:** `recency`, `frequency`, `rating_promedio` y `engagement`.
- **Target futuro:** `churn=1` si el usuario no tiene una interacción en los 90 días siguientes al snapshot; `churn=0` si vuelve a interactuar durante ese horizonte.
- **Test:** los snapshots más recientes, separados por fecha; no se mezclan aleatoriamente filas de fechas anteriores y futuras.
- **Features AutoML:** solo las cuatro variables numéricas. No se envían `dim_usuario_key` ni el target de prueba.

Así se evalúa una predicción temporal, pero no se garantiza que alcance 85% de accuracy. La exactitud depende de lo que realmente contenga la FACT; el notebook imprime el valor medido y marca explícitamente si llega al umbral. No se inventan cifras para satisfacer el documento.

Como comprobación inicial local sobre la fotografía `ingestion_date=2026-10-21/run_20261021_100032.parquet`, el dataset temporal produjo **31,633** filas de usuario-snapshot en **191** periodos; una ejecución exploratoria de Random Forest (30 árboles, profundidad 8) obtuvo **68.47% accuracy** en test temporal (6,450 filas) y **1.90% recall para churn**. Es una medición local, no una salida de Databricks ni la configuración de 100 árboles del notebook. Indica que **el umbral de accuracy >85% aún no está demostrado ni se debe afirmar**; además, el bajo recall de churn no es adecuado para una decisión real de retención. Primero revisa el resultado de AutoML y sus errores por clase en Databricks.

## Preparación previa en Databricks

1. Importa o abre el Repo en Databricks y confirma que está actualizado, incluido `src/ml_churn_model.py`.
2. Usa un cluster compatible con PySpark MLlib. La API de AutoML necesita Databricks Runtime for Machine Learning; para el flujo por interfaz, verifica que AutoML esté habilitado en el workspace.
3. Confirma que el cluster puede leer:

   ```text
   /Volumes/workspace/default/data-lake/data_lake/FACT_INTERACCIONES/ingestion_date=2026-10-21/run_20261021_100032.parquet
   ```

4. Importa `docs/fases3_4_churn_automl.ipynb` como notebook en Databricks. `Fase 3.docx` es la pauta del profesor, no es el archivo de datos que debe seleccionar AutoML.
5. El notebook quedó configurado con `REPO_ROOT = "/Workspace/Repos/CleanRepo/HyperflixBDAMM"` y `MODEL_ROOT = "/Volumes/workspace/default/data-lake/data_lake/models"`, según tus rutas.
6. La ruta `MOVIES_ROOT` no se usa en este notebook: el modelo solicitado es churn de audiencia, así que la entrada correcta es la FACT de interacciones. `FACT_PATH` conserva la ubicación que compartiste para `FACT_INTERACCIONES`; valida que el archivo exista en tu Volume.
7. Revisa `AUTOML_TRAIN_TABLE`. Su valor inicial (`workspace.default.hyperflix_churn_train`) sigue el catálogo/esquema de la ruta Volume compartida; si no tienes permisos `USE CATALOG`, `USE SCHEMA` y `CREATE TABLE`, sustitúyelo por un catálogo/esquema autorizado. No uses un nombre supuesto si el de tu workspace difiere.
8. Ejecuta las celdas superiores en orden y verifica conteos, distribución de churn, fecha de corte del test y métricas. Si el notebook falla porque no hay ambas clases en train/test, inspecciona el intervalo de datos antes de cambiar ventanas.

## Cómo hacer que AutoML vea el dataset

Para subir el notebook, en Databricks abre **Workspace → Import** (en algunas versiones, **Create → Import**), selecciona el archivo `fases3_4_churn_automl.ipynb` desde `docs/` de tu copia local del Repo y confirma la importación. También puedes abrirlo desde Databricks Repos si ese Repo ya está conectado y el `.ipynb` aparece allí. Como `docs/` está ignorado por Git en este proyecto, si el notebook no aparece en Repos, impórtalo desde archivo; no hagas commit de la carpeta para resolverlo.

No se sube `Fase 3.docx` a AutoML. La interfaz necesita datos de entrenamiento tabulares. La celda **Registrar el dataset de entrenamiento en Unity Catalog** del notebook crea una tabla Delta a partir de `automl_train_df`:

```text
workspace.default.hyperflix_churn_train
```

La tabla se escribe con `errorifexists`; si ya existe, el notebook se detiene y pide cambiar el nombre para no sobrescribir datos. El holdout temporal no se guarda dentro de esta tabla. Si la celda falla por permisos, usa un catálogo/esquema en el que tengas permiso de crear tablas y vuelve a ejecutar.

## Pasos de AutoML por interfaz

Los nombres exactos del menú pueden cambiar entre versiones del workspace:

1. Abre **Machine Learning → AutoML** o **Experiments → AutoML**.
2. En **Training dataset**, elige la tabla Delta creada por el notebook. No selecciones `FACT_INTERACCIONES`, la tabla histórica original ni el holdout.
3. En **Prediction type**, elige **Classification**.
4. En **Prediction target**, selecciona `churn`.
5. Elige **F1** como métrica principal. Si aparece una opción de columna temporal, selecciona `snapshot_date` para mantener una división cronológica. El dataset ya excluye el identificador de usuario de las columnas de modelado.
6. Mantén un límite de tiempo compatible con tu clase/cluster e inicia AutoML. La cantidad de algoritmos o trials cambia por versión, disponibilidad y tiempo; no se promete que sean siempre diez ni que todos incluyan XGBoost/LightGBM.
7. Cuando finalice, abre el mejor trial y su experimento MLflow. Abre el notebook generado, revisa las métricas y el gráfico **Feature Importance**.
8. Toma las capturas requeridas:
   - resumen de AutoML con target `churn` y el trial/modelo ganador;
   - notebook/gráfico de importancia de variables.
9. Guarda el enlace del experimento, nombre del mejor modelo, métrica principal, URI del modelo y notebook generado. Son evidencia junto con las capturas.

## Comparar AutoML contra el Random Forest en el mismo test

Para una comparación de ambos modelos en el mismo holdout:

- **Opción recomendada, repetible:** cambia `RUN_AUTOML_API = True` en el notebook y ejecútalo en un Runtime ML compatible. Se registra `best_trial.model_path`, que se reutiliza en la celda de scoring del holdout. La API recibe `automl_train_df` con `time_col="snapshot_date"`; no recibe el test.
- **Si corriste AutoML por UI:** copia el model URI del mejor trial/experimento MLflow en `AUTOML_MODEL_URI` y ejecuta la celda de scoring. El URI debe corresponder al modelo que entrenó con la tabla de train, no al Random Forest.

La comparación usa la etiqueta real futura de `holdout_data` y calcula accuracy, precision, recall, F1 y matriz de confusión. No vuelvas a entrenar ni seleccionar el mejor modelo usando ese holdout.

## Guion académico preciso

> “Construimos snapshots temporales de la audiencia. Con los 180 días previos calculamos recency, frequency, rating promedio y engagement. Definimos churn como no observar una nueva interacción en los 90 días posteriores al snapshot. Reservamos los periodos más recientes como prueba y entrenamos un Random Forest con MLlib. Después AutoML compara modelos usando solo los periodos de entrenamiento. Ambos se evalúan en el mismo holdout; reportamos accuracy, F1, recall de churn y matriz de confusión, sin afirmar resultados que no hayan salido de la ejecución.”

No afirmar que el modelo ya despliega campañas, predice una fuga antes de la inactividad o mejora retención empresarial: el taller evalúa retrospectivamente eventos observados y no incluye una intervención de marketing.

## Evidencia del código

La documentación oficial indica que la UI AutoML permite elegir dataset, tipo de problema, target, métrica y condiciones de ejecución; la API ofrece `databricks.automl.classify`, `time_col` y un `best_trial` con modelo/notebook:

- [Databricks AutoML classification UI](https://docs.databricks.com/aws/en/machine-learning/automl/classification)
- [Databricks AutoML Python API reference](https://docs.databricks.com/aws/en/machine-learning/automl/automl-api-reference)
- [Databricks classification training notebook](https://docs.databricks.com/aws/en/machine-learning/automl/classification-train-api)

La ejecución de AutoML, sus capturas y sus métricas deben generarse en tu workspace; no están incluidas ni pueden comprobarse desde el entorno local.
