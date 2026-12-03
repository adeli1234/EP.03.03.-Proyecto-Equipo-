# Proyecto 1: Recomendador de películas

Guía de trabajo para desarrollar en Windows un recomendador de películas con
filtrado colaborativo basado en ítems y similitud del coseno. La entrega de
código será un notebook de Jupyter (`.ipynb`).

## Entorno recomendado

Se recomienda ejecutar Jupyter y Apache Spark dentro de Docker usando la imagen
`jupyter/pyspark-notebook`. Así se evita instalar y configurar Java y Spark
directamente en Windows. No hace falta crear un entorno virtual local para esta
ruta.

Requisitos previos: Docker Desktop instalado y en ejecución, y Git para obtener
el proyecto.

Desde PowerShell, en la carpeta raíz del repositorio:

```powershell
docker run --rm -it -p 8888:8888 -p 4040:4040 -v "${PWD}:/home/jovyan/work/projects" jupyter/pyspark-notebook
```

Abre en el navegador la URL de Jupyter que aparezca en la terminal y trabaja en
`work/projects`. El puerto `4040` permite consultar la interfaz de Spark cuando
una aplicación esté activa. Al detener el contenedor, el notebook y los datos
permanecen en el repositorio porque la carpeta está montada como volumen.

**Comprobación:** Jupyter abre, el notebook puede guardarse en la carpeta del
repositorio y una celda puede crear una sesión Spark local.

**Prompt para una IA:**
> Prepara este proyecto para trabajar en Windows con un notebook Jupyter y
> PySpark local dentro de Docker usando `jupyter/pyspark-notebook`. Explica cómo
> iniciar Docker Desktop, montar la raíz del repositorio en
> `/home/jovyan/work/projects` y comprobar que el notebook se guarda en el
> repositorio. No instales Spark en Windows.

## Proceso de desarrollo

### 1. Crear el notebook y la sesión Spark

Guarda el notebook en la raíz con un nombre claro, por ejemplo
`recomendador_peliculas.ipynb`. Inicializa Spark en modo local con un nombre
descriptivo para la aplicación.

**Comprobación:** la sesión inicia sin errores, indica que se ejecuta en modo
local y se puede detener limpiamente al final del notebook.

**Prompt para una IA:**
> Crea el notebook `recomendador_peliculas.ipynb` para este proyecto. Añade una
> primera sección que inicialice una sesión local de PySpark con un nombre
> descriptivo y una última sección que la cierre. Incluye una comprobación
> visible de que la sesión se creó correctamente.

### 2. Descargar y revisar el dataset

En PowerShell, crea `DATOS`, descarga el archivo y extráelo:

```powershell
New-Item -ItemType Directory -Force .\DATOS
Invoke-WebRequest -Uri "https://raw.githubusercontent.com/josepgarcia/datos/main/ml-100k.zip" -OutFile .\DATOS\ml-100k.zip
Expand-Archive -Path .\DATOS\ml-100k.zip -DestinationPath .\DATOS -Force
```

Los archivos esperados son `DATOS\ml-100k\u.data` y
`DATOS\ml-100k\u.item`. Conserva el ZIP solo si es útil para la entrega; no es
necesario incluirlo en el repositorio.

**Comprobación:** ambos archivos existen y `u.data` contiene registros separados
por tabuladores; `u.item` contiene registros separados por `|`.

**Prompt para una IA:**
> Añade al notebook una sección de verificación del dataset MovieLens 100k en
> `DATOS/ml-100k`. Comprueba que existen `u.data` y `u.item`, muestra algunas
> filas de cada archivo y confirma que sus separadores son tabulador y `|`
> respectivamente. Si falta un archivo, informa claramente la ruta esperada y
> cómo descargar y extraer el ZIP en Windows.

### 3. Cargar y validar las calificaciones

Lee `u.data` como un archivo sin encabezado y separado por tabuladores. Asígnale
las columnas `userID`, `movieID`, `rating` y `timestamp`; convierte los tipos
numéricos y conserva al menos las tres primeras columnas requeridas por el
análisis.

**Comprobación:** el DataFrame muestra esas columnas y sus tipos son numéricos;
el dataset contiene aproximadamente 100.000 filas. Revisa nulos y unas filas de
muestra antes de continuar.

**Prompt para una IA:**
> En el notebook, carga `DATOS/ml-100k/u.data` con PySpark como archivo
> tabulado sin encabezado. Nombra las columnas `userID`, `movieID`, `rating` y
> `timestamp`, asigna tipos numéricos apropiados y valida el esquema, el número
> de filas, los nulos y algunas filas de muestra. No ocultes errores de lectura.

### 4. Generar pares de películas mediante self-join

Haz un auto-join de las calificaciones consigo mismas usando `userID`. Usa
alias para distinguir las columnas de cada lado y conserva `movieID_A`,
`movieID_B`, `rating_A` y `rating_B`. Filtra inmediatamente con
`movieID_A < movieID_B`: esto elimina tanto los pares espejo `(A, B)/(B, A)`
como las auto-referencias `(A, A)`.

Cada usuario que calificó *n* películas contribuye como máximo
`n(n-1)/2` pares. Los usuarios con una sola calificación no generan pares, lo
cual es esperado.

**Comprobación:** cada fila tiene `movieID_A < movieID_B`, no hay pares con la
misma película, y una muestra contiene solo pares de películas calificadas por
el mismo usuario.

**Prompt para una IA:**
> En el notebook, crea un self-join de las calificaciones por `userID`, con
> alias claros para ambos lados. Conserva los dos IDs de película y sus
> calificaciones y filtra con `movieID_A < movieID_B` antes de agregar. Añade
> verificaciones que demuestren que no hay auto-pares ni pares espejo y explica
> por qué usuarios con una sola calificación no aparecen.

### 5. Agregar y calcular la similitud del coseno

Agrupa por `(movieID_A, movieID_B)` y calcula, sobre los usuarios que calificaron
ambas películas:

- `XX = suma(rating_A * rating_A)`
- `YY = suma(rating_B * rating_B)`
- `XY = suma(rating_A * rating_B)`

Después calcula `similarity = XY / sqrt(XX * YY)`. Descarta o reporta
explícitamente cualquier par cuyo denominador sea cero o nulo; no permitas
resultados `NaN` o infinitos. No promedies las calificaciones antes de calcular
estas sumas.

**Comprobación:** las columnas agregadas existen, cada par aparece una sola vez
después de agrupar, y las similitudes son finitas. Como las calificaciones son
no negativas, los valores válidos deben estar entre 0 y 1, salvo pequeñas
diferencias de precisión numérica.

**Prompt para una IA:**
> Agrupa los pares por `movieID_A` y `movieID_B` y calcula `XX`, `YY` y `XY`
> como sumas de cuadrados y de productos de las calificaciones de usuarios en
> común. Calcula la similitud del coseno `XY / sqrt(XX * YY)`, trata de manera
> explícita denominadores cero o nulos y valida que no haya valores no finitos.
> Mantén los cálculos distribuidos en PySpark.

### 6. Mostrar los diez pares principales con títulos

Ordena por similitud descendente y selecciona los diez pares más similares.
Carga `u.item` como archivo separado por `|` y sin encabezado; utiliza el ID y
el título, teniendo en cuenta que el archivo contiene más columnas. Une el
resultado dos veces con el catálogo, una por cada ID, para mostrar los dos
títulos junto a la similitud.

**Comprobación:** se muestran hasta diez pares ordenados de mayor a menor, con
dos títulos legibles por fila. Revisa cualquier ID sin título y no elimines
silenciosamente resultados por fallos en los cruces.

**Prompt para una IA:**
> Carga el catálogo `u.item` separado por `|` y sin encabezado, seleccionando
> el ID y el título. Toma los diez pares de mayor similitud y haz dos joins con
> el catálogo para obtener ambos títulos. Muestra ID, título y similitud de
> cada película, ordenados de mayor a menor; informa si algún ID no encontró
> título.

### 7. Validar resultados y guardar evidencia

Antes de entregar, ejecuta el notebook completo desde el inicio. Comprueba:

- No hay pares de la misma película ni pares espejo.
- Hay como máximo diez resultados y están ordenados por similitud descendente.
- Las similitudes válidas son finitas y están en el rango esperado.
- Los títulos corresponden a sus IDs; películas de una misma saga pueden
  aparecer próximas, aunque esto no está garantizado.
- El caso de usuarios con una sola película no causa errores.

Guarda el notebook con sus resultados y añade capturas o logs relevantes de una
ejecución exitosa a la entrega. No guardes credenciales ni datos personales en
la evidencia.

**Comprobación:** reiniciar el kernel y ejecutar todas las celdas no produce
errores; la salida final conserva los diez resultados (o menos si el dataset
no generara suficientes pares) y evidencia verificable.

**Prompt para una IA:**
> Revisa y ejecuta de principio a fin el notebook del recomendador. Verifica
> las condiciones de la actividad: ausencia de auto-pares y duplicados espejo,
> similitudes finitas y ordenadas, máximo diez resultados y títulos correctos.
> No cambies resultados para que parezcan correctos. Si una verificación falla,
> localiza y corrige la causa y vuelve a ejecutar el notebook completo. Indica
> qué salidas o capturas conviene conservar como evidencia.

## Resultado esperado

Una tabla con los pares de películas más similares y su similitud del coseno,
expresada con títulos, además del notebook ejecutable y evidencia de su
ejecución. La frase de recomendación puede presentarse como:

> A quienes les gustó *[Película A]*, también les gustó *[Película B]*.
