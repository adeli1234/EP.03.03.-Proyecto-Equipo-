# Proyecto 1: Recomendador de Películas (Filtrado Colaborativo Basado en Ítems)

Sistema que, para cada película, encuentra sus "gemelas" más cercanas a partir de las calificaciones de los usuarios, usando **Similitud del Coseno** sobre el dataset **MovieLens 100k** con **Apache Spark (PySpark)**.

- Repositorio: https://github.com/adeli1234/EP.03.03.-Proyecto-Equipo-.git
- Entregable de código: un único notebook `recomendador_peliculas.ipynb`
- Sistema de trabajo: Windows con Docker Desktop (contenedor `jupyter/pyspark-notebook`)

---

## Decisiones técnicas (léelas antes de empezar)

| Decisión | Elección | Motivo |
|---|---|---|
| API de Spark | **DataFrames** (no RDD) | Self-join, agregaciones y cruce con títulos son más cortos y legibles; el optimizador (Catalyst) planifica el join. Los RDD solo aportarían control manual que aquí no hace falta. |
| Entorno | **Docker** (contenedor `jupyter/pyspark-notebook`) | Reproduce el entorno Linux del enunciado sin instalar Java ni Spark en Windows. |
| Descarga de datos | `wget`/`unzip` desde el notebook | El contenedor es Linux, así que ambos comandos están disponibles. |
| Codificación de `u.item` | `ISO-8859-1` (latin-1) | El archivo no es UTF-8; si no se indica, los títulos con tildes salen corruptos. |

## Estructura final esperada del repositorio

```
.
├── README.md
├── recomendador_peliculas.ipynb
├── .gitignore                  # incluye DATOS/
├── evidencias/                 # capturas y logs de ejecución
└── DATOS/                      # NO se sube a git
    └── ml-100k/ (u.data, u.item, ...)
```

---

## Paso 0. Preparar el entorno

**Objetivo:** tener un Jupyter con Spark funcionando donde ejecutar el notebook.

1. Instala Docker Desktop y ábrelo.
2. Desde la carpeta del repositorio:
   - CMD: `docker run -it -p 8888:8888 -p 4040:4040 -v %cd%:/home/jovyan/work/projects/ jupyter/pyspark-notebook`
   - PowerShell: `docker run -it -p 8888:8888 -p 4040:4040 -v ${PWD}:/home/jovyan/work/projects/ jupyter/pyspark-notebook`
3. Abre en el navegador la URL con token que imprime la terminal (`http://127.0.0.1:8888/lab?token=...`).
4. Si la imagen de Docker Hub no se descarga o está desactualizada, usa `quay.io/jupyter/pyspark-notebook`, que es donde se publica ahora.

### Verificación

- [ ] En una celda, `spark = SparkSession.builder.appName("peliculas").master("local[*]").getOrCreate()` se ejecuta sin error.
- [ ] `spark.version` imprime un número de versión.
- [ ] `http://localhost:4040` muestra la Spark UI mientras corre un job.
- [ ] El notebook está guardado dentro de la carpeta del repo (en el contenedor: `work/projects/`), así que aparece en tu carpeta de Windows.

---

## Paso 1. Descargar y descomprimir el dataset

**Objetivo:** tener `u.data` y `u.item` en `./DATOS/ml-100k/`.

- Celda del notebook:
  ```
  !wget "https://raw.githubusercontent.com/josepgarcia/datos/main/ml-100k.zip" -P ./DATOS
  !unzip -o ./DATOS/ml-100k.zip -d ./DATOS
  ```
- Comprueba la ruta real con `os.listdir("DATOS")`: según el zip, los archivos pueden quedar en `DATOS/ml-100k/` o directamente en `DATOS/`. Ajusta la variable `RUTA` en consecuencia.

### Verificación

- [ ] Existen `u.data` y `u.item` en la ruta usada.
- [ ] `u.data` tiene **100 000** líneas y `u.item` tiene **1 682** líneas.
- [ ] La primera línea de `u.data` es `196	242	3	881250949`.

---

## Paso 2. Carga y preparación de calificaciones

**Objetivo:** un DataFrame `ratings` con columnas `userID`, `movieID`, `rating`.

1. Lee `u.data` con separador tabulador y un esquema explícito (enteros) en lugar de inferirlo.
2. Descarta `timestamp`: no se usa.
3. Cachea el DataFrame (`.cache()`), porque se reutilizará en el self-join.

### Verificación

- [ ] `ratings.printSchema()` muestra `userID`, `movieID`, `rating` como enteros.
- [ ] `ratings.count() == 100000`.
- [ ] Sin nulos en ninguna columna.
- [ ] `ratings` tiene **943** usuarios distintos y **1 682** películas distintas como máximo (puede haber menos si alguna no tiene calificaciones).
- [ ] `rating` está entre 1 y 5.

---

## Paso 3. El gran cruce (self-join)

**Objetivo:** generar todos los pares de películas calificadas por el mismo usuario.

1. Crea dos alias del mismo DataFrame: `a` y `b`.
2. Haz `a.join(b, on="userID")` y renombra columnas: `movieA`, `ratingA`, `movieB`, `ratingB`.
3. En este paso **no filtres todavía**, para poder comprobar el efecto del paso 4. Para ver el tamaño real del cruce, calcula antes solo el conteo; es del orden de varios millones de filas.

Un usuario con una sola película genera solo el par (A, A), que el filtro del paso siguiente eliminará: el caso queda cubierto sin código adicional.

### Verificación

- [ ] El DataFrame resultante tiene 5 columnas útiles: `userID`, `movieA`, `ratingA`, `movieB`, `ratingB`.
- [ ] Su número de filas es igual a `Σ n_u²`, donde `n_u` es el número de películas calificadas por el usuario `u` (calcúlalo con `groupBy("userID").count()`).
- [ ] Hay filas con `movieA == movieB`, filas `(A,B)` y también `(B,A)`.

---

## Paso 4. Filtrado inteligente

**Objetivo:** quedarse solo con pares únicos y distintos.

1. Filtra `movieA < movieB`. Esto elimina de una vez los auto-pares (A, A) y los duplicados espejados (B, A).
2. Para producción, esta condición se puede mover al propio `join` (`on=[userID igual, movieA < movieB]`) y evita materializar el cruce completo. Haz primero la versión en dos pasos para entenderlo, y comprueba que la versión optimizada da el mismo conteo.

### Verificación

- [ ] `pares.filter("movieA >= movieB").count() == 0`.
- [ ] El número de filas es igual a `Σ n_u(n_u − 1)/2`. Coincide con `(conteo del paso 3 − 100 000) / 2`.
- [ ] El conteo de la versión con la condición dentro del join es idéntico.
- [ ] Los usuarios con una única película no aparecen en el resultado.

---

## Paso 5. Calcular la Similitud del Coseno

**Objetivo:** una fila por par de películas con su similitud y el número de usuarios que las calificaron a ambas.

Fórmula: `similitud = XY / (√XX · √YY)`

1. Calcula por fila: `xx = ratingA²`, `yy = ratingB²`, `xy = ratingA · ratingB`.
2. Agrupa por `(movieA, movieB)` y agrega: `sum(xx)`, `sum(yy)`, `sum(xy)` y `count(*)` como `numPares` (usuarios en común).
3. Calcula `score = sum_xy / (sqrt(sum_xx) * sqrt(sum_yy))`, protegiendo el caso de denominador 0.

### Verificación

- [ ] Todos los `score` están en el rango (0, 1], porque las calificaciones son positivas.
- [ ] Un par se calcula también "a mano" con pandas/numpy (filtra los usuarios que calificaron A y B, arma dos vectores y aplica `np.dot(x, y) / (norm(x) * norm(y))`) y coincide con Spark con diferencia menor a `1e-9`.
- [ ] `numPares` de ese par coincide con el número de usuarios que vieron ambas.
- [ ] No hay valores nulos ni `NaN` en `score`.

---

## Paso 6. Filtro de calidad, orden y Top 10

**Objetivo:** mostrar los 10 pares más similares y que tengan sentido.

Un problema conocido: con calificaciones positivas, dos películas vistas por **un solo usuario** que puso 5 y 5 dan similitud 1.0, pero eso es ruido, no una relación real. Por eso se exige un mínimo de evidencia.

1. Define umbrales como parámetros al inicio del notebook, por ejemplo `UMBRAL_SCORE = 0.97` y `MIN_PARES = 50`.
2. Filtra `score > UMBRAL_SCORE` y `numPares > MIN_PARES`.
3. Ordena por `score` descendente (desempata por `numPares` descendente) y toma 10.
4. Prueba además el top 10 **sin** umbrales, para comentar en el informe qué diferencia hay.

### Verificación

- [ ] El resultado tiene exactamente 10 filas, ordenadas de mayor a menor `score`.
- [ ] Todas cumplen `numPares > MIN_PARES`.
- [ ] Sin umbrales, el top está dominado por pares con muy pocos usuarios en común (lo que justifica el filtro).
- [ ] Cambiar los umbrales cambia el resultado de forma coherente.

---

## Paso 7. Títulos reales (el reto)

**Objetivo:** mostrar `"Star Wars (1977)" ↔ "Return of the Jedi (1983)"` en lugar de IDs.

1. Lee `u.item` con separador `|`, **codificación `ISO-8859-1`** y quédate solo con las dos primeras columnas: `movieID`, `title`.
2. Haz dos joins del top 10 con ese DataFrame (uno para `movieA`, otro para `movieB`); usa un `broadcast` porque es una tabla pequeña (1 682 filas).
3. Crea una función `similares_a(titulo, n=10)` que devuelva las películas más parecidas a una dada (recuerda mirar los pares en ambos sentidos: la película puede aparecer como `movieA` o como `movieB`).

### Verificación

- [ ] `peliculas.count() == 1682`.
- [ ] Los títulos con caracteres especiales (tildes, ñ) se ven bien, no como símbolos raros.
- [ ] El top 10 sigue teniendo 10 filas y ningún título es nulo.
- [ ] Los resultados tienen sentido: películas de una misma saga o estilo aparecen juntas (por ejemplo las de Star Wars).
- [ ] `similares_a("Star Wars (1977)")` devuelve películas relacionadas y no incluye la propia película.

---

## Paso 8. Autoevaluación y evidencias

**Objetivo:** demostrar que el trabajo es correcto y dejar constancia.

Responde en una celda markdown al final del notebook:

- [ ] ¿Mi código maneja un usuario con una sola película? (Sí: el filtro `A < B` lo elimina, lo cual es correcto.)
- [ ] ¿He filtrado los pares A-A? (Sí, por `movieA < movieB`.)
- [ ] ¿Los resultados tienen sentido? (Comenta ejemplos concretos, como sagas.)
- [ ] ¿He incluido capturas o logs de la ejecución?

Guarda en `evidencias/`:

1. Captura del notebook con las verificaciones de cada paso y el top 10 con títulos.
2. Captura de la Spark UI (`localhost:4040`) con el job del self-join.
3. Exporta el notebook ejecutado: `jupyter nbconvert --to html recomendador_peliculas.ipynb`.

---

## Paso 9. Entrega en el repositorio

1. Crea un `.gitignore` con `DATOS/`, `.ipynb_checkpoints/` y `__pycache__/`.
2. Antes de subir, ejecuta el notebook completo con **Kernel → Restart & Run All** y confirma que no hay errores.
3. Sube a la rama acordada con el equipo:
   ```
   git add README.md recomendador_peliculas.ipynb evidencias .gitignore
   git commit -m "Proyecto 1: recomendador de películas con similitud del coseno"
   git push
   ```

### Verificación

- [ ] `git status` no muestra `DATOS/`.
- [ ] El notebook se ejecuta de principio a fin sin errores desde cero.
- [ ] En GitHub se ven el notebook (con salidas), el README y la carpeta `evidencias/`.

