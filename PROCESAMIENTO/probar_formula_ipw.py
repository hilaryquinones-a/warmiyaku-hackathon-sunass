"""Pruebas independientes de la fórmula IPW; no requiere Spark ni datos reales."""
from modelo_priorizacion import aporte_pesos, puntaje

assert aporte_pesos(80,70,60,75,0) == 68.5
assert aporte_pesos(80,70,60,75,100) == 73.5
assert aporte_pesos(95,90,90,80,0) == 85.0
assert puntaje(85) == 'Alta'
assert puntaje(73.5) == 'Media'
assert puntaje(40) == 'Baja'
assert puntaje(None) == 'SIN_CLASIFICAR'
print('PRUEBAS DE FORMULA IPW SUPERADAS')
