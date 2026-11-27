"""Modelo económico T03/T04/T05; estructura suministrada (23-12-2025).

Conceptos considerados: agua potable, saneamiento, cargo fijo S/6.30 e IGV 18%.
No es un recibo oficial. Los escenarios usan volúmenes de periodos comparables.
"""
from decimal import Decimal, ROUND_HALF_UP

CARGO_FIJO = Decimal("6.30")
IGV = Decimal("0.18")


def factura_estimada(categoria: str, volumen_m3: float) -> dict:
    v = Decimal(str(volumen_m3))
    if v < 0:
        raise ValueError("El volumen debe ser no negativo")
    if categoria == "T03":
        a = min(v, Decimal(1000))
        b = max(v-Decimal(1000), Decimal(0))
        agua, san = a*Decimal("8.82")+b*Decimal("9.46"), a*Decimal("4.21")+b*Decimal("4.51")
    elif categoria == "T04":
        agua, san = v*Decimal("9.46"), v*Decimal("4.51")
    elif categoria == "T05":
        agua, san = v*Decimal("5.80"), v*Decimal("2.68")
    else:
        raise ValueError("Solo se admiten T03, T04 y T05")
    cent = lambda x: x.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    agua, san = cent(agua), cent(san)
    impuesto = cent((agua + san + CARGO_FIJO) * IGV)
    return {"agua": agua, "saneamiento": san, "cargo_fijo": CARGO_FIJO,
            "igv": impuesto, "total": agua + san + CARGO_FIJO + impuesto}


def factura_spark(col_categoria, col_volumen):
    """Equivalente Spark para cálculos masivos; redondeo monetario a céntimos."""
    from pyspark.sql import functions as F
    v = F.greatest(col_volumen.cast("double"), F.lit(0.0))
    tramo = F.least(v, F.lit(1000.0))
    exceso = F.greatest(v - F.lit(1000.0), F.lit(0.0))
    agua = F.when(col_categoria == "T03", tramo*8.82 + exceso*9.46) \
            .when(col_categoria == "T04", v*9.46) \
            .when(col_categoria == "T05", v*5.80)
    san = F.when(col_categoria == "T03", tramo*4.21 + exceso*4.51) \
           .when(col_categoria == "T04", v*4.51) \
           .when(col_categoria == "T05", v*2.68)
    subtotal = F.round(agua, 2) + F.round(san, 2) + F.lit(6.30)
    return F.round(subtotal + F.round(subtotal * 0.18, 2), 2)
