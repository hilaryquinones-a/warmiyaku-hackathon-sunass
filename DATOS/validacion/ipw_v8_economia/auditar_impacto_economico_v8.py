"""WARMIYAKU - auditoria economica V8 NO OPERATIVA.
Ejecutar desde la carpeta del proyecto: python PROCESAMIENTO/auditar_impacto_economico_v8.py
Entrada: DATOS/validacion/ipw_v7_corregido_detalle (CSV Spark).
Salida: DATOS/validacion/ipw_v8_economia/auditoria_economica_v8.csv y resumen_v8.csv.
No cambia el IPW V7 ni datos originales, reportes o historial.
Tarifas de la estructura proporcionada (no se certifica vigencia para un ciclo individual):
T03 agua 8.82/9.46, saneamiento 4.21/4.51 segun tramo mensual;
T04 agua 9.46, saneamiento 4.51; T05 agua 5.80, saneamiento 2.68.
IGV ilustrativo 18%; cargo fijo excluido del costo *incremental*.
"""
from pathlib import Path
import csv
from decimal import Decimal, ROUND_HALF_UP
ROOT = Path(__file__).resolve().parent.parent
SOURCE = ROOT/'DATOS'/'validacion'/'ipw_v7_corregido_detalle'
OUT = ROOT/'DATOS'/'validacion'/'ipw_v8_economia'
TARIFAS = {'T03': ('8.82','9.46','4.21','4.51'),
           'T04': ('9.46','9.46','4.51','4.51'),
           'T05': ('5.80','5.80','2.68','2.68')}
IGV=Decimal('1.18')
def money(d): return str(d.quantize(Decimal('0.01'),rounding=ROUND_HALF_UP))
def dec(s): return Decimal(str(s))
def main():
    if not SOURCE.is_dir(): raise FileNotFoundError(f'No existe {SOURCE}. Ejecuta primero la V7 corregida.')
    sources=list(SOURCE.glob('part-*.csv'))
    if len(sources)!=1: raise ValueError('Se esperaba un unico CSV Spark en ipw_v7_corregido_detalle')
    OUT.mkdir(parents=True, exist_ok=True)
    dest=OUT/'auditoria_economica_v8.csv'
    fields=['suministro','cod_tarifa','distrito','periodo_inicio','periodo_fin',
            'estado_ipw_v7','prioridad_v7','referencia_apta_v7','exceso_m3',
            'ipw_v7','agua_min_s_igv','agua_max_s_igv',
            'agua_saneamiento_min_s_igv','agua_saneamiento_max_s_igv',
            'supuesto_economico','nota']
    counts={}; source_ids=set(); n=0; candidate=0; min_total=Decimal(0); max_total=Decimal(0)
    with sources[0].open(encoding='utf-8-sig',newline='') as fi, dest.open('w',encoding='utf-8-sig',newline='') as fo:
        reader=csv.DictReader(fi); writer=csv.DictWriter(fo,fieldnames=fields);writer.writeheader()
        needed=['suministro','id_medidor','cod_tarifa','exceso_m3','referencia_apta_v7','prioridad_v7','estado_ipw_v7']
        missing=set(needed)-set(reader.fieldnames or [])
        if missing: raise ValueError('Faltan columnas: '+str(sorted(missing)))
        for r in reader:
            n+=1; tariff=r['cod_tarifa'].strip(); sid=r['suministro']; med=r['id_medidor']
            if tariff not in TARIFAS:raise ValueError(f'Categoria inesperada {tariff!r} en {sid}')
            if (sid,med) in source_ids:raise ValueError('Duplicado '+sid+' / '+med)
            source_ids.add((sid,med)); counts[tariff]=counts.get(tariff,0)+1
            out={k:r.get(k,'') for k in fields}; out['supuesto_economico']='Escenarios marginales, sin cargo fijo ni fecha/ciclo de facturacion confirmado'
            valid=r['referencia_apta_v7'].strip().lower()=='true'
            if valid and r['exceso_m3'].strip():
                vol=dec(r['exceso_m3'])
                if vol<0:raise ValueError('Exceso negativo '+sid)
                a0,a1,s0,s1=map(dec,TARIFAS[tariff]);
                out.update(agua_min_s_igv=money(vol*a0*IGV),agua_max_s_igv=money(vol*a1*IGV),
                           agua_saneamiento_min_s_igv=money(vol*(a0+s0)*IGV),
                           agua_saneamiento_max_s_igv=money(vol*(a1+s1)*IGV))
                out['nota']='T03: posicion en tramos mensuales desconocida; saneamiento solo si corresponde' if tariff=='T03' else 'Saneamiento no verificado; importes referenciales'
                if r['prioridad_v7'] in ('Alta','Media','Baja'):
                    candidate+=1; min_total+=vol*a0*IGV;max_total+=vol*a1*IGV
            else:
                out['nota']='Sin estimacion: no supera controles de referencia/cobertura; no equiparar a S/ 0'
            writer.writerow(out)
    if n!=1453:raise ValueError(f'Esperados 1453, encontrados {n}')
    summary=OUT/'resumen_v8.csv'
    with summary.open('w',newline='',encoding='utf-8-sig') as f:
        w=csv.writer(f);w.writerow(['indicador','valor']);
        for k,v in [('suministros_conservados',n),('T03',counts.get('T03',0)),('T04',counts.get('T04',0)),('T05',counts.get('T05',0)),
                    ('candidatos_alta_media_baja',candidate),('suma_agua_min_candidatos_s_igv',money(min_total)),
                    ('suma_agua_max_candidatos_s_igv',money(max_total))]:w.writerow([k,v])
    print('=== WARMIYAKU V8 - AUDITORIA ECONOMICA ===')
    print('Suministros conservados:',n,'| Categorias:',counts)
    print('Candidatos evaluados con prioridad:',candidate)
    print('Resultado:',dest)
    print('Resumen:',summary)
    print('IMPORTANTE: escenarios, no factura ni cobro oficial. V7 e interfaz intactas.')
if __name__=='__main__': main()
