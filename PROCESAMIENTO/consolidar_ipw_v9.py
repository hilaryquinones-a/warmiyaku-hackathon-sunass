"""WARMIYAKU V9: consolida V7 corregida + escenarios V8; NO modifica Streamlit.

No recalcula ni calibra IPW. Genera una tabla de 7 columnas con los candidatos
experimentales y un control de calidad que contiene los 1,453 suministros.
Los m3 actual/esperado representan solamente HORAS OBSERVADAS comparables.
"""
from __future__ import annotations
import csv
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
V7_DIR = ROOT / 'DATOS' / 'validacion' / 'ipw_v7_corregido_detalle'
V8_FILE = ROOT / 'DATOS' / 'validacion' / 'ipw_v8_economia' / 'auditoria_economica_v8.csv'
OUT = ROOT / 'DATOS' / 'validacion' / 'ipw_v9_consolidado'
PRIORIDADES = ('Alta', 'Media', 'Baja')


def read_v7(folder: Path):
    files = sorted(folder.glob('part-*.csv'))
    if len(files) != 1:
        raise FileNotFoundError(f'Se espera exactamente un archivo part-*.csv en {folder}. Encontrados: {len(files)}')
    return files[0]


def load(path):
    with path.open('r', encoding='utf-8-sig', newline='') as f:
        r = csv.DictReader(f)
        return list(r), list(r.fieldnames or [])


def num(v, label, sid, allow_empty=False):
    if v is None or str(v).strip() == '':
        if allow_empty: return None
        raise ValueError(f'{sid}: falta {label}')
    try: return float(v)
    except (ValueError, TypeError) as e: raise ValueError(f'{sid}: {label} no numerico: {v}') from e


def main():
    v7, cols7 = load(read_v7(V7_DIR))
    v8, cols8 = load(V8_FILE)
    need7 = {'suministro','id_medidor','cod_tarifa','distrito','periodo_inicio','periodo_fin',
             'actual_m3','esperado_m3','actual_h','variacion_pct','exceso_m3',
             'motivo_v6','estabilidad_preliminar','estado_ipw_v7','prioridad_v7',
             'referencia_apta_v7','caso_exploratorio_estricta','ipw_v7','E','V','P','D','C',
             'persistencia_h_medidas'}
    need8 = {'suministro','cod_tarifa','periodo_inicio','periodo_fin','prioridad_v7',
             'agua_min_s_igv','agua_max_s_igv','agua_saneamiento_min_s_igv','agua_saneamiento_max_s_igv'}
    if need7 - set(cols7) or need8 - set(cols8):
        raise ValueError(f'Faltan columnas. V7: {sorted(need7-set(cols7))}; V8: {sorted(need8-set(cols8))}')
    if len(v7) != 1453 or len(v8) != 1453: raise ValueError('Universo distinto de 1453: detener')
    id7 = [r['suministro'] for r in v7]
    id8 = [r['suministro'] for r in v8]
    if len(set(id7)) != 1453 or len(set(id8)) != 1453 or set(id7) != set(id8):
        raise ValueError('Identificadores duplicados o discrepantes entre V7/V8')
    prices = {r['suministro']:r for r in v8}
    table=[]; audit=[]; counter=Counter()
    for r in v7:
        sid = r['suministro']; eco = prices[sid]; state = r['prioridad_v7']
        if r['cod_tarifa'] not in {'T03','T04','T05'}: raise ValueError(f'{sid}: tarifa invalida {r["cod_tarifa"]}')
        for key in ['cod_tarifa','periodo_inicio','periodo_fin','prioridad_v7']:
            if r[key] != eco[key]: raise ValueError(f'{sid}: discrepancia V7/V8 en {key}')
        active=state in PRIORIDADES
        if active and (r['estado_ipw_v7']!='Candidato con referencia estable' or
                       r['referencia_apta_v7'].lower()!='true' or
                       r['caso_exploratorio_estricta'].lower()!='true'):
            raise ValueError(f'{sid}: prioridad activa sin criterios cumplidos')
        score=num(r['ipw_v7'],'IPW',sid,True)
        if active:
            parts=[num(r[x], x,sid) for x in 'EVPDC']
            calculated=round(sum(x*w for x,w in zip(parts,[.30,.25,.20,.20,.05])),2)
            if score is None or abs(calculated-score)>.02: raise ValueError(f'{sid}: IPW inconsistente')
            if (score >= 75 and state != 'Alta') or (50 <= score <75 and state!='Media') or (score <50 and state!='Baja'):
                raise ValueError(f'{sid}: umbral inconsistente')
            actual=num(r['actual_m3'],'actual',sid)
            expected=num(r['esperado_m3'],'esperado',sid)
            hours=num(r['actual_h'],'horas',sid)
            if not (0 <= hours <= 168.01 and actual>=0 and expected>0):
                raise ValueError(f'{sid}: consumo u horas no validas')
            variation=100*(actual/expected-1)
            declared=num(r['variacion_pct'],'variacion',sid)
            if abs(variation-declared)>.11:raise ValueError(f'{sid}: variacion inconsistente')
            eco_min=num(eco['agua_min_s_igv'],'min agua',sid)
            eco_max=num(eco['agua_max_s_igv'],'max agua',sid)
            if eco_max < eco_min or eco_min < 0: raise ValueError(f'{sid}: rango economico inconsistente')
            table.append({'Prioridad':state,'Suministro':sid,'Distrito':r['distrito'],
                          'Consumo actual':f'{actual:.2f}', 'Consumo esperado':f'{expected:.2f}',
                          'Variación':f'{declared:+.2f} %','Acción':'Revisar'})
        counter[state]+=1
        audit.append({
           'suministro':sid,'id_medidor':r['id_medidor'],'distrito':r['distrito'],'cod_tarifa':r['cod_tarifa'],
           'periodo_inicio':r['periodo_inicio'],'periodo_fin':r['periodo_fin'],
           'consumo_actual_m3_intervalos_observados':r['actual_m3'],
           'consumo_esperado_m3_mismas_horas':r['esperado_m3'],
           'horas_observadas':r['actual_h'],'variacion_pct':r['variacion_pct'],
           'exceso_m3':r['exceso_m3'],'persistencia_h_medidas':r['persistencia_h_medidas'],
           'E':r['E'],'V':r['V'],'P':r['P'],'D':r['D'],'C':r['C'],'ipw_experimental':r['ipw_v7'],
           'prioridad_o_estado':state,'estado_ipw_v7':r['estado_ipw_v7'],
           'motivo_v6':r['motivo_v6'],'estabilidad_preliminar':r['estabilidad_preliminar'],
           'escenario_agua_min_s_igv':eco['agua_min_s_igv'],
           'escenario_agua_max_s_igv':eco['agua_max_s_igv'],
           'escenario_agua_saneamiento_min_s_igv':eco['agua_saneamiento_min_s_igv'],
           'escenario_agua_saneamiento_max_s_igv':eco['agua_saneamiento_max_s_igv'],
           'observacion':'EXPERIMENTAL. m3 solo sobre intervalos medidos; no fuga ni factura confirmada.'})
    if sum(counter.values())!=1453:raise ValueError('Error de conservación')
    table.sort(key=lambda r: (PRIORIDADES.index(r['Prioridad']),r['Suministro']))
    OUT.mkdir(parents=True,exist_ok=True)
    files=[(OUT/'tabla_tablero_7_columnas_EXPERIMENTAL.csv',table,
            ['Prioridad','Suministro','Distrito','Consumo actual','Consumo esperado','Variación','Acción']),
           (OUT/'auditoria_1453_suministros.csv',audit,list(audit[0]))]
    for path, rows, fields in files:
        with path.open('w',encoding='utf-8-sig',newline='') as f:
            w=csv.DictWriter(f, fieldnames=fields);w.writeheader();w.writerows(rows)
    with (OUT/'resumen_v9.csv').open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.writer(f);w.writerow(['concepto','cantidad'])
        for k,v in [('Universo T03-T05 con lecturas',1453),('Candidatos experimentales',len(table)),*sorted(counter.items())]:w.writerow([k,v])
    print('V9 CONSOLIDACION TERMINADA: sin modificar interfaz ni V1-V8')
    print('Suministros auditados:',len(audit),'| Candidatos:',len(table))
    print('Prioridades/estados:',dict(counter))
    print('Resultados:',OUT)

if __name__=='__main__': main()
