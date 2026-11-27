# A13: WARMIYAKU

**Hackathon Sunass "Lideresas por el Agua" 2026**
**Desafío 1 – Gestión Comercial (clientes especiales de SEDAPAL)**

Aplicativo web para analizar el consumo de los clientes especiales de SEDAPAL (categorías T03, T04 y T05), detectar consumos inusuales y priorizar los casos que debe revisar el especialista, con un Índice de Priorización (IPW) y un impacto económico referencial.

## Demo en línea
- **Interfaz para la toma de decisiones (tablero):** https://warmiyaku.streamlit.app/?vista=tablero
- **Interfaz de usuario (consumos, casos y reportes):** https://warmiyaku.streamlit.app/?vista=consumos

## Archivo principal
`app_integrado_v11.py`

## Estructura del repositorio
- `app_integrado_v11.py`: aplicación principal (Streamlit)
- `fuentes_ds05_v10.py`: carga de fuentes DS05/DS06 y resultados IPW V9
- `modulo_casos_v11.py`: gestión de casos priorizados
- `modulo_consumos_ds05_v10.py`: consulta de consumos por suministro
- `modulo_reportes_ds05_v11.py`: reportes y PDF de aviso (borrador)
- `correo_api_v11.py`: envío de correo de prueba (requiere variables de entorno, sin claves en el código)
- `DATOS/`: datos originales, procesados (Parquet) y validación
- `PROCESAMIENTO/`: scripts de preparación de datos y cálculo del IPW
- Archivos con `_v9`, `_v10` o `RESPALDO`: versiones anteriores, se conservan como historial del desarrollo

## Cómo ejecutar localmente
```
pip install -r requirements.txt
streamlit run app_integrado_v11.py
```
Requiere Java (para PySpark).

## Tecnologías
Python · Streamlit · PySpark · pandas · Plotly · ReportLab
