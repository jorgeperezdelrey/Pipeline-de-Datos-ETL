# NYC Taxi ETL con PySpark y MySQL

[![DevSecOps](https://github.com/jorgemusin2005-droid/Pipeline-de-Datos-ETL/actions/workflows/devsecops.yml/badge.svg)](https://github.com/jorgemusin2005-droid/Pipeline-de-Datos-ETL/actions/workflows/devsecops.yml)

¿Cómo convertir un fichero de viajes en cifras diarias de demanda e ingresos sin contar dos veces el mismo trayecto? Este pipeline lee los registros de Yellow Taxi, valida y depura los viajes con PySpark y carga cinco tablas analíticas en MySQL.

[Transformaciones](src/etl/transform.py) · [Pruebas con Spark](tests/test_transform.py) · [Datos de ejemplo](tests/fixtures/trips.csv) · [Esquema SQL](sql/init.sql)

## Prueba rápida con cinco registros

Desde la raíz del repositorio, con Docker y Compose v2, ejecuta el mismo comando que usa [GitHub Actions](.github/workflows/devsecops.yml).

```sh
docker compose -f compose.test.yml run --rm spark-tests
```

Docker descarga la imagen de Spark 3.5.0 la primera vez. Las dos pruebas se ejecutan sin red, sin credenciales y sin arrancar MySQL. La muestra es ficticia y se lee desde un CSV para facilitar su revisión.

| Etapa | Resultado esperado |
| --- | --- |
| Entrada | 5 filas, incluida una repetida, una sin distancia y otra con la llegada anterior a la salida. |
| Silver | Quedan 2 viajes válidos de 10 y 20 minutos. Se comprueba también la velocidad calculada. |
| Gold | Para el 3 de enero de 2024 y la zona 101, se obtienen 2 viajes, 3 pasajeros, 6 millas y 36,00 USD. |

La prueba verifica la limpieza, el importe de cada viaje y la agregación diaria. La lectura del Parquet oficial y la carga JDBC se ejecutan en el recorrido completo.

## Arquitectura

```mermaid
flowchart LR
    A["NYC TLC · Parquet"] --> B["Bronze"]
    B --> C["PySpark · Silver"]
    C --> D["Gold · cinco tablas"]
    Z["Catálogo de zonas · CSV"] --> D
    D --> E["MySQL 8.4"]
    E --> F["JupyterLab"]
```

- **Bronze** conserva los viajes publicados por NYC TLC. [El extractor](src/etl/extract.py) almacena el catálogo de zonas por separado.
- **Silver** normaliza fechas y tipos, filtra viajes inválidos y elimina duplicados. Los resultados se particionan por fecha de recogida.
- **Gold** genera dos dimensiones (`dim_date` y `dim_zone`), una tabla de hechos (`fact_trips`) y dos agregados (`agg_daily_demand` y `agg_zone_revenue`).
- [El proceso principal](src/main.py) escribe las cinco tablas en Parquet y las carga por JDBC en MySQL.

## Ejecución completa

### 1. Preparar el entorno

Usa Docker Compose v2 y Python 3.10 o posterior para el extractor. Copia `.env.example` en `.env` y asigna valores locales distintos a `MYSQL_PASSWORD`, `MYSQL_ROOT_PASSWORD` y `JUPYTER_TOKEN`. Mantén ese archivo fuera de Git.

```powershell
Copy-Item .env.example .env
```

En macOS o Linux usa `cp .env.example .env`. Después de editar el archivo, ejecuta estos comandos desde la raíz.

```sh
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

### 2. Descargar los datos originales

El archivo mensual se obtiene de [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). El extractor utiliza los [viajes de enero de 2024](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet) y el [catálogo de zonas](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv).

```sh
python -m pip install requests tqdm
python -m src.etl.extract
```

Comprueba que existan `data/bronze/yellow_tripdata_2024-01.parquet` y `data/raw/taxi_zones/taxi_zone_lookup.csv`. El extractor conserva los archivos existentes. Usa `python -m src.etl.extract --force` únicamente para volver a descargarlos.

### 3. Ejecutar las transformaciones y la carga

```sh
docker compose exec pyspark-jupyter python -m src.main
```

La carga MySQL actual usa `append`. Antes de repetirla sobre la misma base, comprueba los datos ya cargados. Para automatizar reintentos haría falta una estrategia de sustitución por lote o de deduplicación en destino.

### 4. Consultar el resultado

Abre [JupyterLab](http://127.0.0.1:8888) con tu `JUPYTER_TOKEN`. La interfaz de Spark está en [el puerto 4040](http://127.0.0.1:4040) mientras se ejecuta la aplicación. Para conectar un cliente MySQL, usa `127.0.0.1:3307`, la base `nyc_taxi_dw`, el usuario `etl_user` y tu contraseña local. En la red de Compose, el servidor es `mysql:3306`.

```sql
SELECT date_key, pickup_location_id, total_trips, total_revenue
FROM agg_daily_demand
ORDER BY total_trips DESC, date_key, pickup_location_id
LIMIT 10;
```

Para detener los servicios y conservar el volumen MySQL, usa `docker compose down`.

## Alcance y mantenimiento

Los puertos se publican en la interfaz local. La [configuración JDBC](src/config/settings.py) exige TLS y admite `MYSQL_TLS_MODE=VERIFY_IDENTITY` si se configura el almacén de confianza. Si se cambia de mes, revisa las columnas obligatorias y opcionales antes de reutilizar las transformaciones.
