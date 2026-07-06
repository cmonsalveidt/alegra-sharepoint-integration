import requests
import base64
import os
import sys
import logging
import time
from datetime import datetime
from dotenv import load_dotenv

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.sharepoint_connector import SharePointConnector


def setup_logging():
    """Configurar el sistema de logging."""
    if not os.path.exists('logs'):
        os.makedirs('logs')

    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    log_filename = f"logs/contactos_historico_{timestamp}.log"

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler(log_filename, encoding='utf-8'),
            logging.StreamHandler()
        ]
    )

    console_handler = logging.getLogger().handlers[1]
    console_handler.setLevel(logging.INFO)

    return log_filename


def _build_headers(encoded_credentials):
    return {
        "accept": "application/json",
        "authorization": f"Basic {encoded_credentials}"
    }


def obtener_credenciales_alegra(logger):
    """Obtener credenciales de Alegra desde token directo o email/password."""
    basic_token = os.getenv("alegra_basic_token", "").strip()
    if basic_token:
        if basic_token.lower().startswith("basic "):
            basic_token = basic_token[6:].strip()
        logger.info("Usando alegra_basic_token desde variables de entorno")
        return basic_token

    username = os.getenv("email", "").strip()
    password = os.getenv("password", "").strip()

    if not username or not password:
        logger.error("Credenciales de Alegra no encontradas en variables de entorno")
        return None

    credentials = f"{username}:{password}"
    return base64.b64encode(credentials.encode()).decode()


def obtener_ultimo_id_contacto(encoded_credentials, logger):
    """Obtener el último ID de contacto disponible en Alegra."""
    url = "https://api.alegra.com/api/v1/contacts?order_direction=DESC&order_field=id"

    try:
        response = requests.get(url, headers=_build_headers(encoded_credentials), timeout=30)

        if response.status_code == 200:
            data = response.json()
            if isinstance(data, list) and len(data) > 0:
                ultimo_id = int(data[0].get('id', 0) or 0)
                logger.info(f"Último ID de contacto encontrado: {ultimo_id}")
                return ultimo_id

            logger.warning("La consulta de contactos no devolvió registros")
            return 0

        logger.error(f"Error obteniendo último ID de contacto: {response.status_code} - {response.text}")
        return 0

    except Exception as e:
        logger.error(f"Error obteniendo último ID de contacto: {str(e)}")
        return 0


def obtener_contacto_por_id(encoded_credentials, contacto_id, logger, intentos=3):
    """Consultar un contacto específico por ID en Alegra."""
    url = f"https://api.alegra.com/api/v1/contacts/{contacto_id}"

    for intento in range(1, intentos + 1):
        try:
            response = requests.get(url, headers=_build_headers(encoded_credentials), timeout=30)

            if response.status_code == 200:
                return response.json()

            if response.status_code == 404:
                return None

            if response.status_code == 429:
                espera = min(intento * 2, 8)
                logger.warning(f"Rate limit en contacto {contacto_id}; reintentando en {espera}s")
                time.sleep(espera)
                continue

            logger.warning(
                f"Contacto {contacto_id} no disponible: {response.status_code} - {response.text}"
            )
            return None

        except Exception as e:
            if intento == intentos:
                logger.error(f"Error consultando contacto {contacto_id}: {str(e)}")
                return None

            time.sleep(1)

    return None


def normalizar_identificacion(identification):
    """Normalizar el campo de identificación que puede llegar con estructuras diferentes."""
    if identification is None:
        return ''

    if isinstance(identification, str):
        return identification

    if isinstance(identification, (int, float)):
        return str(identification)

    if isinstance(identification, dict):
        for key in ['number', 'value', 'identification']:
            value = identification.get(key)
            if value:
                return str(value)

    return ''


def normalizar_nombre(contacto):
    """Resolver nombre para mostrar usando los campos disponibles."""
    nombre_directo = contacto.get('name')
    if nombre_directo:
        return str(nombre_directo)

    first_name = contacto.get('firstName', '')
    last_name = contacto.get('lastName', '')
    nombre_compuesto = f"{first_name} {last_name}".strip()
    if nombre_compuesto:
        return nombre_compuesto

    company = contacto.get('company')
    if company:
        return str(company)

    return ''


def procesar_contacto(contacto):
    """Transformar contacto de Alegra al esquema de SharePoint."""
    return {
        'ID_Contacto': str(contacto.get('id', '') or ''),
        'Identificacion': normalizar_identificacion(contacto.get('identification')),
        'Nombre': normalizar_nombre(contacto),
        'Email': str(contacto.get('email') or ''),
    }


def send_contacto_sharepoint(token, site_id, list_id, contacto_data, logger):
    """Subir contacto a lista de SharePoint."""
    try:
        id_alegra = str(contacto_data.get('ID_Contacto', ''))
        nombre_contacto = contacto_nombre(contacto_data)
        identificacion = contacto_data.get('Identificacion', '')
        email = contacto_data.get('Email', '')

        # Mapeo según nombres internos confirmados por la lista Contactos:
        # Title -> Identificacion, IDAlegra -> ID Alegra, Nombre y Email.
        fields_variations = [
            {
                "Title": identificacion,
                "IDAlegra": id_alegra,
                "Nombre": nombre_contacto,
                "Email": email,
            },
            {
                "Title": identificacion,
                "IDAlegra": id_alegra,
            },
        ]

        url = f"https://graph.microsoft.com/v1.0/sites/{site_id}/lists/{list_id}/items"
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json"
        }

        for fields in fields_variations:
            item_data = {'fields': fields}
            response = requests.post(url, headers=headers, json=item_data, timeout=30)
            if response.status_code == 201:
                return response.json().get('id')

        logger.error(
            f"Error HTTP subiendo contacto {contacto_data.get('ID_Contacto')}: "
            f"{response.status_code} - {response.text}"
        )
        return None

    except Exception as e:
        logger.error(f"Error subiendo contacto {contacto_data.get('ID_Contacto')}: {str(e)}")
        return None


def contacto_nombre(contacto_data):
    nombre = contacto_data.get('Nombre', '')
    if nombre:
        return nombre
    return str(contacto_data.get('ID_Contacto', ''))


def subir_contactos_en_lotes(contactos, site_url, list_name_contactos, logger, lote_size=100):
    """Subir contactos a SharePoint en lotes para evitar timeouts."""
    try:
        if not contactos:
            logger.info("No hay contactos para subir")
            return True

        sp_connector = SharePointConnector()
        token = sp_connector.get_azure_token()
        site_id = sp_connector.get_site_id(token, site_url)
        list_id = sp_connector.get_list_id(token, site_id, list_name_contactos)

        if not list_id:
            logger.error(f"No se pudo obtener el ID de la lista {list_name_contactos}")
            return False

        total_contactos = len(contactos)
        contactos_exitosos = 0
        contactos_error = 0

        logger.info(f"Iniciando subida de {total_contactos} contactos en lotes de {lote_size}")

        for inicio in range(0, total_contactos, lote_size):
            fin = min(inicio + lote_size, total_contactos)
            lote_actual = inicio // lote_size + 1
            total_lotes = (total_contactos + lote_size - 1) // lote_size

            logger.info(f"Procesando lote {lote_actual}/{total_lotes}: contactos {inicio + 1} a {fin}")

            for contacto_data in contactos[inicio:fin]:
                contacto_sp_id = send_contacto_sharepoint(
                    token,
                    site_id,
                    list_id,
                    contacto_data,
                    logger,
                )

                if contacto_sp_id:
                    contactos_exitosos += 1
                else:
                    contactos_error += 1

            if lote_actual < total_lotes:
                time.sleep(1)

        logger.info("RESUMEN DE SUBIDA DE CONTACTOS")
        logger.info(f"Contactos exitosos: {contactos_exitosos}")
        logger.info(f"Contactos con errores: {contactos_error}")

        return contactos_exitosos > 0

    except Exception as e:
        logger.error(f"Error en subida de contactos: {str(e)}")
        return False


def main():
    log_file = setup_logging()
    logger = logging.getLogger(__name__)

    logger.info("=" * 60)
    logger.info("INICIO DEL PROCESO HISTÓRICO DE CONTACTOS ALEGRA")
    logger.info("=" * 60)

    try:
        load_dotenv()
        logger.info("Variables de entorno cargadas")

        site_url = os.getenv("site_url")
        list_name_contactos = os.getenv("list_contactos", "Contactos")
        limite_prueba = int(os.getenv("CONTACTOS_LIMITE_PRUEBA", "0") or "0")

        logger.info(f"Site URL: {site_url}")
        logger.info(f"Lista Contactos: {list_name_contactos}")
        if limite_prueba > 0:
            logger.info(f"MODO PRUEBA ACTIVO: se procesarán solo los primeros {limite_prueba} contactos")

        if not site_url:
            logger.error("URL de SharePoint no encontrada en variables de entorno")
            return False

        encoded_credentials = obtener_credenciales_alegra(logger)
        if not encoded_credentials:
            return False

        ultimo_id = obtener_ultimo_id_contacto(encoded_credentials, logger)
        if ultimo_id == 0:
            logger.warning("No fue posible determinar un último ID válido")
            return False

        ultimo_id_a_procesar = ultimo_id
        if limite_prueba > 0:
            ultimo_id_a_procesar = min(ultimo_id, limite_prueba)

        logger.info(f"Iniciando recorrido de contactos desde ID 1 hasta ID {ultimo_id_a_procesar}")

        contactos_procesados = []
        ids_encontrados = 0
        ids_sin_registro = 0

        for contacto_id in range(1, ultimo_id_a_procesar + 1):
            contacto = obtener_contacto_por_id(encoded_credentials, contacto_id, logger)

            if contacto is None:
                ids_sin_registro += 1
            else:
                contactos_procesados.append(procesar_contacto(contacto))
                ids_encontrados += 1

            if contacto_id % 100 == 0:
                logger.info(
                    f"Avance: {contacto_id}/{ultimo_id_a_procesar} IDs revisados | "
                    f"encontrados: {ids_encontrados} | vacíos: {ids_sin_registro}"
                )
                time.sleep(0.2)

        logger.info("=" * 60)
        logger.info("RESUMEN DE EXTRACCIÓN DE CONTACTOS")
        logger.info("=" * 60)
        logger.info(f"Último ID revisado: {ultimo_id_a_procesar}")
        logger.info(f"Último ID total disponible en Alegra: {ultimo_id}")
        logger.info(f"Contactos encontrados: {ids_encontrados}")
        logger.info(f"IDs sin registro: {ids_sin_registro}")

        if not contactos_procesados:
            logger.warning("No se encontraron contactos para procesar")
            return True

        logger.info("INICIANDO SUBIDA DE CONTACTOS A SHAREPOINT")
        success = subir_contactos_en_lotes(
            contactos_procesados,
            site_url,
            list_name_contactos,
            logger,
            lote_size=100,
        )

        logger.info("=" * 60)
        logger.info("RESUMEN FINAL DEL PROCESO HISTÓRICO DE CONTACTOS")
        logger.info("=" * 60)
        logger.info(f"Contactos procesados: {len(contactos_procesados)}")
        logger.info(f"Datos subidos a lista: {'SI' if success else 'NO'}")
        logger.info(f"Archivo de log: {log_file}")

        print("Proceso histórico de contactos completado:")
        print(f"  IDs revisados: 1 a {ultimo_id_a_procesar}")
        print(f"  Contactos encontrados: {len(contactos_procesados)}")
        print(f"  Log: {log_file}")

        return success

    except Exception as e:
        logger.error(f"Error crítico en el proceso principal: {str(e)}")
        logger.error("Detalles del error:", exc_info=True)
        print(f"ERROR: {str(e)}. Ver detalles en: {log_file}")
        return False


if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)
