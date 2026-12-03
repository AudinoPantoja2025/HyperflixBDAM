# Guía de desarrollo y sustentación — Fases 3 y 4

## Alcance

Estas fases continúan el clasificador de películas de la Fase 2:

- **Objetivo:** predecir la categoría IMDb `Alta` cuando `imdb_rating >= 7.0`; de lo contrario, `Baja`.
- **Variables predictoras:** `year`, `runtime`, `imdb_votes` y `num_mflix_comments`.
- **Fase 3:** cargar el Random Forest ya entrenado y medir su desempeño en el test independiente.
- **Fase 4:** ejecutar Databricks AutoML con el conjunto de entrenamiento y comparar su mejor modelo con el Random Forest usando el mismo test.

El notebook que implementa el flujo está en [`fases3_4_automl_hyperflix.ipynb`](./fases3_4_automl_hyperflix.ipynb). Las rutas de datos y del modelo se basan en las indicadas para la Fase 2. El notebook señala un error si no encuentra la fotografía; verifica que sea la misma entrada usada al entrenar, no cambies a otra fotografía sin actualizar y documentar la comparación.

## Antes de comenzar

1. Importa o abre el Repo en el workspace de Databricks y confirma que contiene `src/ml_movie_classifier.py` y `src/ml_movie_automl.py`.
2. Usa un cluster compatible con Spark MLlib. Para ejecutar la **API** de AutoML se requiere un Databricks Runtime for Machine Learning que incluya AutoML. Si esa API no está disponible, utiliza el flujo opcional por interfaz gráfica.
3. Confirma que el usuario del cluster tiene permisos de lectura sobre:
   - `/Volumes/workspace/default/data-lake/data_lake/processed/movies/ingestion_date=2026-10-21/run_20261021_100032.parquet`
   - `/Volumes/workspace/default/data-lake/data_lake/models/movie_rating_rf/`
4. Abre el notebook y, si el Repo tiene otra ubicación, cambia `REPO_ROOT` en la celda de configuración. No cambies las variables, el umbral ni la fotografía para “hacer coincidir” resultados.
5. Ejecuta las celdas en orden. La primera celda de datos informa la fuente, conteos y clases; compáralos con la ejecución Fase 2. Si el modelo o los conteos no corresponden, detente y confirma qué modelo y fotografía se deben usar.

## Fase 3: evaluación del modelo ya entrenado

El notebook busca el directorio `run_...` más reciente bajo el directorio de modelos Fase 2 y lo carga como `PipelineModel`. No reentrena el Random Forest. Después prepara de nuevo la fotografía, aplica la misma partición estratificada con semilla `42`, obtiene predicciones sobre test y presenta:

- `accuracy`, `weightedPrecision`, `weightedRecall` y `f1`;
- precisión y recall separados para `Alta` y `Baja`;
- matriz de confusión;
- una muestra de predicciones, junto con la categoría real, la predicha y el vector `probability`.

La selección del modelo por fecha solo es adecuada si el último `run_...` corresponde a esta Fase 2 y a esta fotografía. Si existen ejecuciones posteriores o de otros datos, cambia `RF_MODEL_PATH` para apuntar al run correcto (o retira la selección automática y especifica la ruta exacta antes de ejecutar). El artefacto del modelo por sí solo no guarda en esta versión una relación verificable entre el run, la fotografía de origen y los IDs de test.

### Interpretación

- **Accuracy:** fracción total de clasificaciones correctas. Puede ocultar diferencias entre `Alta` y `Baja`.
- **Precision de Alta:** de todas las películas que el modelo llamó `Alta`, qué proporción sí era `Alta`.
- **Recall de Alta:** de todas las películas realmente `Alta`, qué proporción encontró. Si el recall es bajo, hay películas bien valoradas que el modelo clasificó como `Baja`.
- **F1:** equilibrio entre precisión y recall. El valor mostrado por Spark es ponderado para las clases.
- **Matriz de confusión:** las filas son la categoría real y las columnas la predicha. La diagonal contiene aciertos; fuera de ella están los errores.
- **`probability`:** puntuaciones por clase que produce el Random Forest; se interpretan en el orden de clases que Spark mantiene en el modelo, no como una columna de porcentaje ya formateada.

Para la sustentación, explica también el error más importante para el objetivo del taller. Por ejemplo, muchos falsos negativos de `Alta` significan que el sistema tiende a subestimar películas con buena calificación. No concluyas que el modelo “es bueno” solo por accuracy.

## Fase 4: ejecutar AutoML

### Opción A — API de AutoML en el notebook

1. Comprueba que la celda de preflight dice `AutoML Python API disponible: True`.
2. Revisa `Features AutoML`, `Target` y `Filas disponibles para AutoML`. El target debe ser `rating_category`; las únicas features deben ser las cuatro de Fase 2 que existan en los datos.
3. Ejecuta la celda de AutoML. Esta operación puede tardar hasta el timeout configurado (30 minutos). Solo recibe `train_data`; el test queda fuera del entrenamiento y la selección.
4. Guarda para el informe el ID/enlace del experimento MLflow, el mejor trial, sus métricas, `model_path` y `notebook_path`. La estructura de campos del resumen puede variar con la versión del Runtime; la celda muestra los atributos disponibles.
5. Ejecuta las celdas de comparación. El modelo AutoML ganador predice sobre el mismo `test_data` usado en Fase 3.

Si AutoML no está incluido en el Runtime, la celda termina con un error explícito y no genera resultados ficticios. Cambia a un Runtime ML compatible o sigue la opción B.

### Opción B — Interfaz de AutoML

1. Ejecuta `SHOW CATALOGS` y consulta los esquemas a los que tienes acceso. No uses un catálogo o esquema supuesto.
2. Solo si tienes permisos y te conviene usar la interfaz, asigna en el notebook un nombre completo autorizado a `AUTOML_TABLE`. Ejecuta esa celda para guardar **solo train** como Delta. La escritura falla si la tabla ya existe, en lugar de sobrescribirla.
3. Abre la pantalla AutoML del workspace (el menú exacto depende de la versión), selecciona la tabla train, el tipo **Classification**, `rating_category` como target y **F1** como métrica principal.
4. Espera la ejecución y registra el mejor algoritmo, el experimento MLflow y el notebook generado por AutoML.
5. Para que la comparación sea equivalente, carga el modelo ganador y evalúalo sobre el `test_data` reservado. La interfaz puede ofrecer automáticamente un split propio; ese resultado interno **no** reemplaza la comparación en el test independiente del notebook.

No escribas el resultado del flujo gráfico como si hubiera salido de la API. Anota qué opción utilizaste y conserva el experimento como evidencia.

## Comparación y conclusiones

La tabla final compara, sobre el mismo test, accuracy, precisión ponderada, recall ponderado y F1 ponderado de:

1. Random Forest de Fase 2, ya entrenado.
2. Mejor modelo que seleccionó AutoML a partir de train.

Interpreta las métricas por clase y las matrices de confusión, no únicamente la métrica que AutoML maximizó. Si un modelo mejora F1 pero pierde recall de `Alta`, describe explícitamente esa compensación. No presentes una mejora como causal ni como garantía para otros datos.

### Evidencias que conviene guardar

- fotografía de entrada y sus conteos/clases;
- ruta del modelo Fase 2 cargado;
- métricas y matriz de confusión de cada modelo en el mismo test;
- tabla de comparación;
- nombre/enlace del experimento MLflow y del trial ganador;
- notebook generado por AutoML y sus parámetros;
- breve conclusión sobre errores de `Alta` y `Baja`, limitaciones y trabajo futuro.

La importancia de variables o las gráficas disponibles en el notebook generado ayudan a explicar el modelo, pero no demuestran causalidad. La ejecución de AutoML y sus métricas solo se consideran resultados cuando se hayan obtenido en el workspace; no están fijados ni inventados en este documento.

## Guion breve de sustentación

> “En la Fase 2 definimos una clasificación binaria a partir del umbral IMDb de 7.0: Alta desde 7.0 y Baja por debajo. Para evitar fuga de información no usamos el rating como predictor; usamos año, duración, votos y comentarios. En la Fase 3 cargamos el Random Forest ya entrenado y medimos sus predicciones en un conjunto de prueba separado. La matriz de confusión muestra los aciertos y los errores por categoría, y el recall de Alta nos indica cuántas películas realmente Alta logramos detectar. En la Fase 4 entregamos únicamente el entrenamiento a AutoML, que compara algoritmos y registra los trials en MLflow. Finalmente evaluamos el modelo ganador en el mismo test reservado, para poder comparar ambos enfoques de forma justa. Las métricas describen esta fotografía de datos; no garantizan el mismo resultado en otra colección.”

Completa el guion con los valores realmente producidos por el workspace. No reemplaces las partes en blanco con las métricas de una ejecución local distinta.
