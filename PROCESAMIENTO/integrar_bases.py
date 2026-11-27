"""WARMIYAKU | Paso 3: integrar DS05 (Parquet) y DS06 (CSV) con PySpark.

Desde la carpeta principal Warmiyacu:
    python PROCESAMIENTO/integrar_bases.py

NO modifica los datos originales, el Parquet DS05 ni la interfaz.
"""
from pathlib import Path
import csv
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAIZ = Path(__file__).resolve().parent.parent
ORIGINALES = RAIZ / 'DATOS' / 'originales'
PROCESADOS = RAIZ / 'DATOS' / 'procesados'
VALIDACION = RAIZ / 'DATOS' / 'validacion'
ENTRADA_DS05 = PROCESADOS / 'ds05_intervalos'
SALIDA_TOTAL = PROCESADOS / 'ds05_ds06_integrados'
SALIDA_OBJETIVO = PROCESADOS / 'ds05_ds06_t03_t04_t05'
REPORTE = VALIDACION / 'resumen_integracion_ds06.csv'


def encontrar_ds06():
    if not ORIGINALES.is_dir():
        raise FileNotFoundError(f'Falta la carpeta: {ORIGINALES}')
    encontrados = [p for p in ORIGINALES.iterdir()
                   if p.is_file() and p.name.lower() == 'ds06_maestro_telemetria.csv']
    if not encontrados:
        raise FileNotFoundError(f'No existe ds06_maestro_telemetria.csv en {ORIGINALES}')
    return encontrados[0]


def registrar_reporte(metr, ruta):
    ruta.parent.mkdir(parents=True, exist_ok=True)
    with ruta.open('w', newline='', encoding='utf-8-sig') as f:
        w = csv.writer(f)
        w.writerow(['indicador', 'cantidad'])
        for k, v in metr.items():
            w.writerow([k, v])


def main():
    if not ENTRADA_DS05.is_dir():
        raise FileNotFoundError(
            f'No encuentro {ENTRADA_DS05}\n'
            'Primero ejecuta python PROCESAMIENTO/preparar_telemetria.py'
        )
    ds06_path = encontrar_ds06()
    PROCESADOS.mkdir(parents=True, exist_ok=True)
    VALIDACION.mkdir(parents=True, exist_ok=True)
    print('\n========== WARMIYAKU | INTEGRACIÓN DS05 + DS06 ==========', flush=True)
    print(f'DS05 procesado: {ENTRADA_DS05}', flush=True)
    print(f'DS06 original:  {ds06_path}', flush=True)
    print('Los archivos de origen NO serán modificados.', flush=True)

    spark = (SparkSession.builder.master('local[*]')
             .appName('WARMIYAKU_Integracion_DS06')
             .config('spark.sql.session.timeZone', 'America/Lima')
             .config('spark.sql.shuffle.partitions', '8')
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        lecturas = spark.read.parquet(str(ENTRADA_DS05))
        maestro_raw = (spark.read.option('header', True).option('sep', ',')
                       .option('encoding', 'UTF-8').csv(str(ds06_path)))
        obligatorias = {'suministro', 'id_medidor', 'cod_tarifa', 'distrito',
                        'categoria_tarifaria', 'vol_mensual_mediano_m3'}
        for nombre, tabla in [('DS05', lecturas), ('DS06', maestro_raw)]:
            faltan = obligatorias.intersection({'suministro', 'id_medidor'}) - set(tabla.columns)
            if faltan:
                raise ValueError(f'Faltan columnas clave en {nombre}: {sorted(faltan)}')
        faltan = obligatorias - set(maestro_raw.columns)
        if faltan:
            raise ValueError(f'Faltan columnas en DS06: {sorted(faltan)}')

        lecturas = (lecturas.withColumn('suministro', F.trim('suministro'))
                    .withColumn('id_medidor', F.trim('id_medidor')))
        maestro = (maestro_raw.withColumn('suministro', F.trim('suministro'))
                   .withColumn('id_medidor', F.trim('id_medidor'))
                   .withColumn('cod_tarifa', F.upper(F.trim('cod_tarifa')))
                   .withColumn('distrito', F.trim('distrito'))
                   .withColumn('categoria_tarifaria', F.trim('categoria_tarifaria'))
                   .withColumn('vol_mensual_mediano_m3', F.col('vol_mensual_mediano_m3').cast('double')))
        # Comprobación crucial: una clave duplicada en el maestro multiplicaría lecturas.
        duplicados = (maestro.groupBy('suministro', 'id_medidor').count()
                      .filter(F.col('count') > 1).count())
        if duplicados:
            raise ValueError(f'DS06 contiene {duplicados} pares suministro-medidor repetidos. No se realizará el cruce.')

        # Conserva toda DS05; solo se atribuyen datos comerciales si ambas claves coinciden.
        maestro_campos = ['suministro', 'id_medidor', 'distrito', 'ubigeo', 'lat', 'lon',
                          'cod_tarifa', 'categoria_tarifaria', 'confianza_cruce',
                          'vol_mensual_mediano_m3', 'fecha_registro_plataforma']
        maestro_campos = [c for c in maestro_campos if c in maestro.columns]
        unido = lecturas.join(F.broadcast(maestro.select(*maestro_campos)),
                              ['suministro', 'id_medidor'], 'left')
        unido = (unido
                 .withColumn('cruce_ds06', F.when(F.col('cod_tarifa').isNotNull() | F.col('distrito').isNotNull(),
                                                F.lit('COINCIDE')).otherwise(F.lit('SIN_COINCIDENCIA')))
                 .withColumn('categoria_objetivo',
                             F.col('cod_tarifa').isin('T03', 'T04', 'T05')))
        # La categoría desconocida NO se transforma en T03/T04/T05.
        objetivo = unido.filter((F.col('cruce_ds06') == 'COINCIDE') & F.col('categoria_objetivo'))

        # Conteos de control. Se calculan antes de guardar para detectar problemas.
        total_ds05 = lecturas.count()
        total_unido = unido.count()
        if total_ds05 != total_unido:
            raise ValueError(f'Error: DS05 tiene {total_ds05} filas y el cruce {total_unido}.')
        sin_cruce = unido.filter(F.col('cruce_ds06') == 'SIN_COINCIDENCIA').count()
        suministro_sin_cruce = (unido.filter(F.col('cruce_ds06') == 'SIN_COINCIDENCIA')
                                .select('suministro').distinct().count())
        target_rows = objetivo.count()
        metr = {
            'filas_ds05_procesadas': total_ds05,
            'filas_ds06_maestro': maestro.count(),
            'pares_duplicados_ds06': duplicados,
            'filas_despues_cruce': total_unido,
            'filas_sin_coincidencia_ds06': sin_cruce,
            'suministros_sin_coincidencia_ds06': suministro_sin_cruce,
            'filas_t03_t04_t05': target_rows,
            'suministros_t03_t04_t05': objetivo.select('suministro').distinct().count(),
            'filas_con_tarifa_vacia_o_otra': unido.filter(~F.col('categoria_objetivo')).count(),
            'suministros_ds06_sin_lecturas_ds05':
                maestro.join(lecturas.select('suministro', 'id_medidor').distinct(),
                             ['suministro', 'id_medidor'], 'left_anti').count(),
        }
        print('\nRESULTADOS DEL CRUCE:', flush=True)
        for nombre, n in metr.items():
            print(f'  {nombre}: {n:,}', flush=True)
        print('\nREGISTROS POR TARIFA (conservando categorías fuera del alcance):', flush=True)
        for r in unido.groupBy('cod_tarifa').count().orderBy('cod_tarifa').collect():
            print(f"  {r['cod_tarifa'] or 'SIN TARIFA'}: {r['count']:,}", flush=True)

        # Salidas separadas. No se toca ds05_intervalos.
        unido.write.mode('overwrite').parquet(str(SALIDA_TOTAL))
        objetivo.write.mode('overwrite').parquet(str(SALIDA_OBJETIVO))
        registrar_reporte(metr, REPORTE)
        print(f'\nBase integrada: {SALIDA_TOTAL}', flush=True)
        print(f'Base T03/T04/T05: {SALIDA_OBJETIVO}', flush=True)
        print(f'Informe: {REPORTE}', flush=True)
        print('\n¡INTEGRACIÓN DS06 FINALIZADA!', flush=True)
        print('Nota: no se ha estimado facturación ni confirmado ninguna fuga.', flush=True)
    finally:
        spark.stop()


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(f'\nERROR AL INTEGRAR DS06: {exc}', file=sys.stderr, flush=True)
        raise
