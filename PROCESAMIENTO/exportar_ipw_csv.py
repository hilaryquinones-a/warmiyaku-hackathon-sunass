"""Exporta el resultado IPW preliminar a CSV para auditoría externa.
No modifica los Parquet, los datos originales ni la interfaz de WARMIYAKU.
Ejecutar desde la carpeta raíz Warmiyacu:
    python PROCESAMIENTO/exportar_ipw_csv.py
"""
from pathlib import Path
import csv
import sys
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT / 'DATOS' / 'procesados' / 'ipw_preliminar'
OUTDIR = ROOT / 'DATOS' / 'validacion' / 'exportacion_ipw'


def main():
    if not SOURCE.is_dir():
        raise FileNotFoundError(f'No encuentro la carpeta Parquet: {SOURCE}')
    OUTDIR.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.master('local[2]')
             .appName('WARMIYAKU_exportar_IPW')
             .config('spark.sql.session.timeZone', 'America/Lima')
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    try:
        df = spark.read.parquet(str(SOURCE))
        print('Columnas encontradas:', ', '.join(df.columns), flush=True)
        print('Registros:', df.count(), flush=True)
        # One CSV via coalesce: only ~1,453 rows according to the preliminary run.
        csv_temp = OUTDIR / 'csv_temporal'
        (df.coalesce(1).write.mode('overwrite').option('header', True)
         .option('encoding', 'UTF-8').csv(str(csv_temp)))
        csv_parts = list(csv_temp.glob('part-*.csv'))
        if len(csv_parts) != 1:
            raise RuntimeError(f'Se esperaban 1 parte CSV, se encontraron {len(csv_parts)}')
        destination = OUTDIR / 'ipw_detalle_por_suministro.csv'
        import shutil
        shutil.copy2(csv_parts[0], destination)
        print('EXPORTACION IPW FINALIZADA.', flush=True)
        print('CSV para compartir:', destination, flush=True)
        print('El Parquet original NO fue modificado.', flush=True)
    finally:
        spark.stop()

if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        print(f'ERROR AL EXPORTAR IPW: {exc}', file=sys.stderr, flush=True)
        raise
