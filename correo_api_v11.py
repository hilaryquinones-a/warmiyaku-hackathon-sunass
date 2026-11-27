"""Correo API de prueba de WARMIYAKU, sin datos reales de clientes.

Usa SendGrid v3 con la API key mediante variables de entorno. Nunca guarda
claves en código. Solo se ejecuta con un clic explícito en Streamlit.
"""
from __future__ import annotations
import json
import os
import re
from urllib import request, error

EMAIL_RE = re.compile(r"^[^\s@]+@[^\s@]+\.[^\s@]+$")


def correo_valido(valor: str) -> bool:
    return bool(EMAIL_RE.fullmatch((valor or "").strip())) and len(valor.strip()) <= 254


def configuracion_lista() -> bool:
    return bool(os.getenv("WARMIYAKU_SENDGRID_API_KEY", "").strip() and
                correo_valido(os.getenv("WARMIYAKU_EMAIL_REMITENTE", "")))


def enviar_correo_prueba(destinatario: str) -> None:
    """Envía SOLO texto de prueba; ninguna lectura, identificación ni PDF.

    No se usa para notificaciones productivas. Requiere configuración y click.
    """
    destinatario = destinatario.strip()
    if not correo_valido(destinatario):
        raise ValueError("Introduce una dirección de correo válida")
    clave = os.getenv("WARMIYAKU_SENDGRID_API_KEY", "").strip()
    remitente = os.getenv("WARMIYAKU_EMAIL_REMITENTE", "").strip()
    if not clave or not correo_valido(remitente):
        raise RuntimeError("Falta configurar la API o el correo remitente verificado")
    body = {
        "personalizations": [{"to": [{"email": destinatario}]}],
        "from": {"email": remitente},
        "subject": "[PRUEBA] Conexión de correo WARMIYAKU — sin datos de clientes",
        "content": [{"type": "text/plain", "value":
            "Este es un correo técnico de prueba de WARMIYAKU. "
            "No es un aviso oficial de SEDAPAL, ni implica una incidencia confirmada. "
            "No contiene datos de clientes ni información de consumo."}],
    }
    req = request.Request(
        "https://api.sendgrid.com/v3/mail/send",
        data=json.dumps(body).encode("utf-8"), method="POST",
        headers={"Authorization": "Bearer " + clave, "Content-Type": "application/json"},
    )
    try:
        with request.urlopen(req, timeout=15) as response:
            if response.status not in (200, 201, 202):
                raise RuntimeError(f"Respuesta inesperada del proveedor ({response.status})")
    except error.HTTPError as exc:
        # No exponemos detalles de cabeceras ni claves en el mensaje.
        raise RuntimeError(f"Proveedor rechazó la solicitud (HTTP {exc.code}). Verifica dominio remitente y API key") from None
    except error.URLError:
        raise RuntimeError("No se pudo conectar al servicio de correo; comprueba Internet") from None
