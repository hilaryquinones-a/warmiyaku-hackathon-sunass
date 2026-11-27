from modelo_priorizacion_v2 import ipw_formula
assert ipw_formula(100,100,100,100,100)==100
assert ipw_formula(0,0,0,0,0)==0
assert ipw_formula(50,50,50,50,0)==47.5
try:
    ipw_formula(-1,0,0,0,0)
except ValueError:
    pass
else:
    raise AssertionError('Debe rechazar componentes inválidos')
print('PRUEBAS DEL IPW V2 SUPERADAS')
