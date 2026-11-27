from calcular_ipw_v7 import formula_ipw
assert formula_ipw(80,70,60,75,100)==73.5
assert formula_ipw(80,70,60,75,0)==68.5
assert formula_ipw(95,90,90,80,0)==85.0
try:
    formula_ipw(110,0,0,0,0)
except ValueError:
    pass
else:
    raise AssertionError('Se esperaba control de rango')
print('PRUEBAS DEL IPW V7 SUPERADAS')
