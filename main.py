import os
import sys
import logging
import runpy
from datetime import datetime
from dotenv import load_dotenv

import ingresos.facturas_venta
import ingresos.pagos_ingresos
import ingresos.sincronizador_alegra_sharepoint  
import egresos.facturas_compra

def setup_logging():
    """Configurar logging para el main"""
    if not os.path.exists('logs'):
        os.makedirs('logs')

    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    log_filename = f"logs/main_ingresos_{timestamp}.log"

    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(levelname)s - %(message)s',
        handlers=[
            logging.FileHandler(log_filename, encoding='utf-8'),
            logging.StreamHandler()
        ]
    )

    return log_filename

def ejecutar_script(module_name, nombre_script, logger):
    """Ejecutar un script empaquetado como módulo dentro del .exe"""
    logger.info(f"Iniciando ejecución de {nombre_script}...")

    try:
        # Ejecutar el módulo y atrapar sys.exit() para que no cierre el programa principal
        runpy.run_module(module_name, run_name="__main__")
        logger.info(f"{nombre_script} completado exitosamente")
        return True

    except SystemExit as e:
        # Captura el sys.exit() del módulo y lo maneja sin cerrar el .exe
        exit_code = e.code if isinstance(e.code, int) else 0
        if exit_code == 0:
            logger.info(f"{nombre_script} completado exitosamente (exit {exit_code})")
            return True
        else:
            logger.error(f"{nombre_script} terminó con código {exit_code}")
            return False

    except Exception as e:
        logger.error(f"Error ejecutando {nombre_script}: {str(e)}", exc_info=True)
        return False

def cargar_env():
    # Si es PyInstaller, usar carpeta temporal _MEIPASS
    if getattr(sys, "frozen", False):
        env_path = os.path.join(sys._MEIPASS, ".env")
    else:
        env_path = ".env"

    if os.path.exists(env_path):
        load_dotenv(env_path)
    else:
        print(f"[ADVERTENCIA] No se encontró .env en: {env_path}")

def main():
    """Función principal que ejecuta todos los scripts de ingresos"""
    log_file = setup_logging()
    logger = logging.getLogger(__name__)

    print("=" * 60)
    print("EJECUTOR PRINCIPAL - PROCESAMIENTO DE INGRESOS")
    print("=" * 60)
    print(f"Log: {log_file}")
    print()

    cargar_env()
    logger.info("Variables de entorno cargadas")

    scripts_config = [
        {
            'module': 'ingresos.facturas_venta',
            'name': 'Facturas de Venta',
            'description': 'Extrae facturas diarias desde Alegra'
        },
        {
            'module': 'egresos.facturas_compra',
            'name': 'Facturas de Compra',
            'description': 'Extrae facturas de compra desde Alegra'
        },
        {
            'module': 'ingresos.pagos_ingresos',
            'name': 'Pagos de Ingresos',
            'description': 'Extrae pagos diarios desde Alegra'
        },
        {
            'module': 'ingresos.sincronizador_alegra_sharepoint',
            'name': 'Sincronizador',
            'description': 'Sincroniza pagos sin cliente asignado'
        }
    ]

    logger.info("INICIO DEL PROCESAMIENTO PRINCIPAL")
    logger.info("=" * 60)

    total_scripts = len(scripts_config)
    scripts_exitosos = 0
    scripts_fallidos = 0

    for i, script_config in enumerate(scripts_config, 1):
        module_name = script_config['module']
        script_name = script_config['name']
        script_desc = script_config['description']

        print(f"[{i}/{total_scripts}] Ejecutando: {script_name}")
        print(f"    Descripción: {script_desc}")

        logger.info(f"[{i}/{total_scripts}] Iniciando {script_name}")
        logger.info(f"Módulo: {module_name}")
        logger.info(f"Descripción: {script_desc}")

        success = ejecutar_script(module_name, script_name, logger)

        if success:
            scripts_exitosos += 1
            print(f"    Completado exitosamente")
        else:
            scripts_fallidos += 1
            print(f"    Falló - Ver log para detalles")

        print()
        logger.info("-" * 40)

    logger.info("=" * 60)
    logger.info("RESUMEN FINAL DEL PROCESAMIENTO")
    logger.info("=" * 60)
    logger.info(f"Total de scripts: {total_scripts}")
    logger.info(f"Scripts exitosos: {scripts_exitosos}")
    logger.info(f"Scripts fallidos: {scripts_fallidos}")

    success_rate = (scripts_exitosos / total_scripts) * 100 if total_scripts > 0 else 0
    logger.info(f"Tasa de éxito: {success_rate:.1f}%")

    print("=" * 60)
    print("RESUMEN FINAL")
    print("=" * 60)
    print(f"Scripts ejecutados: {total_scripts}")
    print(f"Exitosos: {scripts_exitosos}")
    print(f"Fallidos: {scripts_fallidos}")
    print(f"Tasa de éxito: {success_rate:.1f}%")
    print(f"Log detallado: {log_file}")

    if scripts_fallidos == 0:
        logger.info("Todos los scripts se ejecutaron exitosamente")
        print("\nProcesamiento completado exitosamente")
        return True
    elif scripts_exitosos > 0:
        logger.warning("Procesamiento completado con algunos errores")
        print(f"\nProcesamiento completado con {scripts_fallidos} errores")
        return True
    else:
        logger.error("Todos los scripts fallaron")
        print("\nProcesamiento falló completamente")
        return False

def ejecutar_modo_desarrollo():
    print("MODO DESARROLLO ACTIVADO")
    logging.getLogger().setLevel(logging.DEBUG)
    return main()

def mostrar_ayuda():
    print("=" * 60)
    print("EJECUTOR PRINCIPAL - PROCESAMIENTO DE INGRESOS")
    print("=" * 60)
    print()
    print("Uso:")
    print("  python main.py              - Ejecutar procesamiento normal")
    print("  python main.py --dev        - Ejecutar en modo desarrollo")
    print("  python main.py --help       - Mostrar esta ayuda")
    print()

if __name__ == "__main__":
    if len(sys.argv) > 1:
        arg = sys.argv[1].lower()
        if arg in ['--help', '-h', 'help']:
            mostrar_ayuda()
            sys.exit(0)
        elif arg in ['--dev', '-d', 'dev']:
            success = ejecutar_modo_desarrollo()
        else:
            print(f"Argumento no reconocido: {sys.argv[1]}")
            print("Usa 'python main.py --help' para ver opciones")
            sys.exit(1)
    else:
        success = main()

    sys.exit(0 if success else 1)