# Integración Alegra ↔ SharePoint

Documentación técnica y funcional completa del proyecto. El objetivo de este documento es que **cualquier persona que reciba este proyecto pueda entenderlo, operarlo, mantenerlo y extenderlo sin depender de quien lo construyó**.

---

## 1. ¿Qué hace este programa?

Es un conjunto de scripts en Python que **extrae información contable de Alegra** (facturas de venta, facturas de compra, pagos, cuentas contables, items y contactos) y la **sube automáticamente a listas de SharePoint**, para que el equipo pueda consultar, cruzar y reportar esa información desde SharePoint/Power BI/Power Automate sin tener que entrar a Alegra.

En resumen:

```
Alegra (API REST)  --->  Scripts Python  --->  Microsoft Graph API  --->  Listas de SharePoint
```

El proceso principal (`main.py`) está pensado para ejecutarse **una vez al día** (normalmente vía el Programador de tareas de Windows, usando el `.exe` generado con PyInstaller) y procesa la información **del día anterior**.

Adicionalmente hay scripts de:
- **Sincronización/autocorrección**: detecta registros que quedaron incompletos (pagos sin cliente o sin factura porque Alegra aún no los había vinculado) y los reconstruye cuando la información ya está completa.
- **Carga histórica** (`historicos/`): para poblar SharePoint con datos de un rango de fechas o para "sanar" huecos de días en que el proceso diario no corrió.
- **Cargas puntuales/manuales**: catálogo de items y plan de cuentas contables (no se ejecutan automáticamente, se corren a mano cuando se necesita refrescar esos catálogos).

---

## 2. Arquitectura general

```
┌─────────────────────┐
│      main.py         │   Orquestador diario (empaquetado como AlegraIngresos.exe)
└─────────┬────────────┘
          │ ejecuta en orden:
          ▼
1) ingresos/facturas_venta.py            → Facturas de venta del día anterior
2) egresos/facturas_compra.py            → Facturas de compra nuevas (por ID)
3) ingresos/pagos_ingresos.py            → Pagos del día anterior
4) ingresos/sincronizador_alegra_sharepoint.py → Repara pagos/facturas incompletos

          Todos usan:
          ▼
┌─────────────────────────────┐
│ core/sharepoint_connector.py │  Autenticación Azure AD + resolución de Site/List ID
└─────────────────────────────┘
          │
          ▼
   Microsoft Graph API (https://graph.microsoft.com)
          │
          ▼
   Listas de SharePoint (Facturas, Items, Pagos, Retenciones, etc.)
```

Scripts que **no** forman parte del flujo automático diario y se ejecutan manualmente cuando se necesitan:
- `items/items.py` — catálogo completo de productos/servicios.
- `cuentas_contables/cuentas_contables.py` — plan de cuentas contables (con jerarquía padre/hijo).
- Todo `historicos/` — cargas por rango de fechas/IDs (backfill).

---

## 3. Estructura de carpetas

```
├── main.py                                  # Orquestador del proceso diario
├── AlegraIngresos.spec                      # Configuración de PyInstaller para generar el .exe
├── requirements.txt                         # Dependencias Python
├── .env                                     # Credenciales y configuración (NO se versiona en git)
│
├── core/
│   ├── sharepoint_connector.py              # Autenticación Azure AD + helpers de Graph API
│   └── sharepoint_uploader.py               # Utilidad genérica para subir archivos/Excel a SharePoint
│
├── ingresos/                                # Todo lo relacionado con ventas/ingresos
│   ├── facturas_venta.py                    # Facturas de venta del día anterior
│   ├── pagos_ingresos.py                    # Pagos recibidos del día anterior
│   └── sincronizador_alegra_sharepoint.py   # Reparación de pagos/facturas incompletos
│
├── egresos/
│   └── facturas_compra.py                   # Facturas de compra (bills) nuevas, por ID
│
├── cuentas_contables/
│   └── cuentas_contables.py                 # Carga manual del plan de cuentas
│
├── items/
│   └── items.py                             # Carga manual del catálogo de productos
│
├── historicos/                              # Scripts de backfill (uso manual, no automático)
│   ├── facturas_ventas_historico.py
│   ├── facturas_compra_historico.py
│   ├── pagos_historico.py
│   ├── contactos_historico.py               # Carga histórica de contactos (clientes/proveedores)
│   └── debug_contactos_api.py               # Script de diagnóstico de la API de contactos (no productivo)
│
└── logs/                                    # Logs generados en cada ejecución (no se versiona)
```

> **Nota:** `historicos/contactos_historico.py` y `historicos/debug_contactos_api.py` son trabajo reciente que aún no se ha confirmado (commit) en git al momento de escribir este documento. Revisar `git status` antes de continuar el trabajo.

---

## 4. Flujo diario paso a paso (`main.py`)

1. Crea la carpeta `logs/` si no existe y configura un log con timestamp: `logs/main_ingresos_YYYYMMDD_HHMMSS.log`.
2. Carga las variables de entorno desde `.env` (o desde la carpeta temporal de PyInstaller si corre como `.exe`).
3. Ejecuta, en este orden, cada script como si fuera un módulo (`runpy.run_module`), capturando errores para que si uno falla, los demás igual se ejecuten:
   1. `ingresos.facturas_venta`
   2. `egresos.facturas_compra`
   3. `ingresos.pagos_ingresos`
   4. `ingresos.sincronizador_alegra_sharepoint`
4. Imprime un resumen final (cuántos scripts corrieron bien/mal) y termina con código de salida `0` si al menos uno fue exitoso, o `1` si todos fallaron.

Uso manual:
```bash
python main.py            # Ejecución normal
python main.py --dev      # Igual, pero con logging en modo DEBUG
python main.py --help     # Ayuda
```

**Importante:** los scripts de facturas de venta y pagos usan la fecha "de ayer" (`date.today() - timedelta(days=1)`). Si el proceso no corre un día (equipo apagado, tarea programada falló, etc.), esos datos **no se recuperan solos** — hay que usar los scripts de `historicos/` para ese rango de fechas puntual.

---

## 5. Detalle de cada módulo

### 5.1 `core/sharepoint_connector.py`
Clase `SharePointConnector`, usada por todos los demás scripts. Provee:
- `get_azure_token()`: obtiene un token de acceso de Azure AD usando **flujo de credenciales de cliente (client credentials / app-only)** con `tenant_id`, `client_id` y `client_secret`, con scope `https://graph.microsoft.com/.default`.
- `get_site_id(token, site_url)`: resuelve el `site_url` (ej. `https://empresa.sharepoint.com/sites/MiSitio`) al ID interno del sitio en Graph.
- `get_list_id(token, site_id, list_name)`: busca una lista de SharePoint por su **nombre visible** (`displayName`) y devuelve su ID interno.

Cada script vuelve a pedir token/site/list en cada llamada (no hay caché entre invocaciones), lo cual es sencillo pero implica llamadas HTTP repetidas — ver sección de "Deuda técnica".

### 5.2 `core/sharepoint_uploader.py`
Clase de utilidad `SharePointUploader` para subir **archivos** (Excel, PDF, imágenes, etc.) a una biblioteca de documentos de SharePoint (no a listas). Sabe crear carpetas si no existen, subir DataFrames de pandas como Excel, listar archivos, etc. **No se usa actualmente en el flujo automático** (`main.py`); es una herramienta lista para usar si en el futuro se necesita, por ejemplo, subir un reporte Excel generado por algún proceso.

### 5.3 `ingresos/facturas_venta.py` — Facturas de venta
- Consulta `GET /api/v1/invoices?date=<ayer>` en Alegra.
- Por cada factura extrae: datos generales, cliente, vendedor, **centro de costo**, CUFE/estado DIAN, items, **retenciones aplicadas** y **retenciones sugeridas**.
- Sube en cascada a 4 listas de SharePoint, en este orden (porque las siguientes necesitan el ID que devuelve SharePoint al crear la factura, para enlazar por *lookup*):
  1. Lista de **Facturas** (`list_facturas`)
  2. Lista de **Items** de esa factura (`list_items`)
  3. Lista de **Retenciones aplicadas** (`list_retenciones_facturas`)
  4. Lista de **Retenciones sugeridas** (`list_retenciones_sugeridas`)
- Si no hay facturas para la fecha, termina exitosamente sin subir nada (no es un error).

### 5.4 `ingresos/pagos_ingresos.py` — Pagos recibidos
- Consulta `GET /api/v1/payments?date=<ayer>` en Alegra.
- Cada pago se "aplana" (una fila por cada relación) en 4 tipos de registro (`Tipo_Registro`):
  - `PAGO_SIMPLE`: pago sin factura ni categoría asociada.
  - `PAGO_CON_FACTURA`: una fila por cada factura que el pago cancela.
  - `PAGO_CON_CATEGORIA`: una fila por cada categoría contable (ingreso directo sin factura).
  - `PAGO_CON_ANTICIPO`: una fila por cada anticipo aplicado al pago (`appliedAdvances` en Alegra).
- Todo se sube a una sola lista (`list_pagos`), usando un campo booleano `Anticipo` para diferenciar los registros de anticipo del resto.

### 5.5 `ingresos/sincronizador_alegra_sharepoint.py` — Reparación de datos incompletos
Este es el script más complejo del proyecto. Existe porque **en Alegra, un pago puede crearse antes de que quede vinculado a un cliente o a una factura** (por ejemplo, primero se registra el recaudo y después se concilia). Si `pagos_ingresos.py` sube ese pago el día que se creó, queda incompleto en SharePoint para siempre — a menos que algo lo revise después.

`SincronizadorAlegra` hace dos pasadas sobre **todos** los pagos ya guardados en SharePoint (no filtra por fecha):

- **Parte 1 — Pagos sin cliente:** busca en SharePoint pagos donde `ID_x0020_Cliente` o `Nombre_x0020_Cliente` estén vacíos. Para cada uno, vuelve a consultar el pago en Alegra por su ID. Si **ahora sí tiene cliente**, borra todos los registros de ese pago en SharePoint y los vuelve a crear con la información actualizada (estrategia **DELETE + CREATE**, no hace `PATCH`/actualización).
- **Parte 2 — Pagos con cliente pero sin factura:** mismo mecanismo, pero busca pagos que sí tienen cliente/proveedor asignado pero no tienen `ID_x0020_Factura`. Si en Alegra ya aparece la factura asociada, recrea el pago.
- **Efecto en cascada:** cuando un pago recreado queda vinculado a una factura, el sincronizador también **recrea la factura completa** (borra factura + items + retenciones aplicadas + retenciones sugeridas de esa factura en SharePoint, y los vuelve a crear desde el dato fresco de Alegra). Esto es porque cuando se subió la factura por primera vez, es posible que aún no tuviera todas sus retenciones calculadas.

Al final imprime un resumen detallado de cuántos pagos/facturas/items/retenciones se revisaron, recrearon o quedaron sin cambios (`self.stats`).

> Este script recorre **todos** los pagos y facturas de las listas (con paginación) en cada ejecución para filtrar en Python (no usa filtros OData del lado del servidor). A medida que las listas crezcan, esto se vuelve más lento — ver "Deuda técnica" al final.

### 5.6 `egresos/facturas_compra.py` — Facturas de compra
A diferencia de los scripts de ingresos, **no filtra por fecha**, sino por **ID incremental**:
1. Recorre la lista de SharePoint de facturas de compra y busca el `Title` (que guarda el ID de Alegra) más alto ya subido (`obtener_ultimo_id_sharepoint`).
2. Pide a Alegra `GET /api/v1/bills?...order_direction=DESC&order_field=id`, que trae las facturas ordenadas de más nueva a más vieja, y se detiene en cuanto encuentra un ID menor o igual al último ya guardado.
3. Sube las facturas nuevas (con sus **categorías** e **impuestos**, incluyendo IVA) y sus **retenciones** a 3 listas: `list_facturas_compra`, `list_categorias_compra`, `list_retenciones_compra`.

Esta estrategia por ID es más robusta que la de fecha: si el proceso no corre uno o varios días, al ejecutarse de nuevo **recupera automáticamente todo lo que falte**, sin necesidad de un script histórico aparte.

### 5.7 `cuentas_contables/cuentas_contables.py` — Plan de cuentas (manual)
Descarga `GET /api/v1/categories?format=plain` (todas las cuentas contables en formato plano) y las sube a SharePoint respetando la jerarquía padre-hijo:
1. **Primera pasada:** sube las cuentas raíz (sin `idParent`).
2. **Segunda pasada:** sube las cuentas con padre, buscando el ID de SharePoint del padre ya creado y enlazándolo por *lookup*.

No se ejecuta automáticamente desde `main.py`. Se debe correr a mano (`python -m cuentas_contables.cuentas_contables`) cuando el plan de cuentas cambie.

### 5.8 `items/items.py` — Catálogo de productos (manual)
Descarga **todos** los items de Alegra con paginación (`GET /api/v1/items`, de a 30) y sube a SharePoint solo tres campos por ahora: `Title` (nombre), `Categoria` y `Precio_x0020_Principal`. El script procesa muchos más datos del item (inventario, impuestos, precios múltiples) de los que finalmente envía — queda disponible en el diccionario `item_data` por si se decide ampliar la lista de SharePoint más adelante.

No se ejecuta automáticamente. Correr a mano cuando el catálogo cambie.

### 5.9 `historicos/` — Cargas de respaldo (backfill)
Mismos procesos que las versiones "diarias", pero iterando un **rango de fechas** (`FECHA_INICIO` a `FECHA_FIN`, o por rango de **IDs** en el caso de contactos) en vez de solo "ayer". Se usan para:
- Poblar SharePoint por primera vez con datos históricos.
- Rellenar huecos si el proceso diario no corrió uno o varios días.

Archivos:
- `facturas_ventas_historico.py` — igual a `facturas_venta.py` pero por rango de fechas.
- `facturas_compra_historico.py` — igual a `facturas_compra.py` pero por rango de fechas (en vez de por ID).
- `pagos_historico.py` — igual a `pagos_ingresos.py` pero por rango de fechas, y sube en lotes de 50 con pausas para no saturar SharePoint/Alegra. **Nota:** esta versión histórica de pagos aún no contempla los anticipos (`appliedAdvances`), a diferencia de `pagos_ingresos.py`.
- `contactos_historico.py` — recorre los contactos de Alegra **por ID** (del 1 al último ID existente, consultando de a uno) y los sube a la lista `Contactos` (`list_contactos`). Soporta una variable `CONTACTOS_LIMITE_PRUEBA` para probar con pocos IDs antes de correr la carga completa. También soporta autenticarse con un token ya codificado (`alegra_basic_token`) en vez de `email`/`password`.
- `debug_contactos_api.py` — script suelto para probar manualmente la respuesta de la API de contactos de Alegra. Es una herramienta de diagnóstico, no hace parte de ningún proceso productivo.

Estos scripts **no** se llaman desde `main.py`; se ejecutan manualmente cuando se necesitan, por ejemplo:
```bash
python -m historicos.facturas_ventas_historico
python -m historicos.pagos_historico
python -m historicos.contactos_historico
```

---

## 6. Variables de entorno (`.env`)

El archivo `.env` vive en la raíz del proyecto y **no se sube a git** (está en `.gitignore`). Cuando se empaqueta como `.exe`, PyInstaller lo incluye dentro del ejecutable (ver `AlegraIngresos.spec`, línea `datas=[('.env', '.')]`), así que **para cambiar credenciales hay que reconstruir el `.exe`**.

### Credenciales de Alegra
| Variable | Obligatoria | Descripción |
|---|---|---|
| `email` | Sí (si no se usa `alegra_basic_token`) | Usuario/correo de la cuenta de Alegra. |
| `password` | Sí (si no se usa `alegra_basic_token`) | Contraseña o **token de API** de Alegra (Alegra permite generar un token para usar como password en la autenticación Basic). |
| `alegra_basic_token` | No | Alternativa: credencial Basic ya codificada en base64, lista para usar. Solo la usan actualmente `contactos_historico.py` y `debug_contactos_api.py`. Si empieza con `"Basic "`, el prefijo se recorta automáticamente. |

### Credenciales de Azure AD / Microsoft Graph (SharePoint)
| Variable | Obligatoria | Descripción |
|---|---|---|
| `tenant_id` | Sí | ID del tenant de Azure AD (Entra ID) de la organización. |
| `client_id` | Sí | ID de la aplicación (App Registration) registrada en Azure AD. |
| `client_secret` | Sí | Secreto de esa aplicación. **Los secretos de Azure AD expiran** (normalmente a 6, 12 o 24 meses) — ver sección de mantenimiento. |
| `site_url` | Sí | URL completa del sitio de SharePoint, ej. `https://empresa.sharepoint.com/sites/Contabilidad`. |

La aplicación de Azure AD debe tener permisos de **aplicación** (no delegados) tipo `Sites.ReadWrite.All` sobre Microsoft Graph, con consentimiento de administrador otorgado. Sin esto, `get_azure_token()` funciona pero las llamadas a Graph devolverán `403`.

### Nombres de listas de SharePoint
Todas se referencian por **nombre visible** (`displayName`), no por ID fijo, así que si alguien renombra una lista en SharePoint, el proceso deja de encontrarla.

| Variable | Valor por defecto si no está definida | Lista destino |
|---|---|---|
| `list_facturas` | *(sin default, obligatoria)* | Facturas de venta |
| `list_items` | *(sin default, obligatoria)* | Items de facturas de venta |
| `list_pagos` | *(sin default, obligatoria)* | Pagos (ingresos) |
| `list_retenciones_facturas` | `Retenciones Facturas Venta` | Retenciones aplicadas a facturas de venta |
| `list_retenciones_sugeridas` | `Retenciones Sugerida Factura Venta` | Retenciones sugeridas de facturas de venta |
| `list_facturas_compra` | `Facturas de Compra` | Facturas de compra |
| `list_categorias_compra` | `Categorias Facturas Compra` | Categorías de facturas de compra |
| `list_retenciones_compra` | `Retenciones Facturas de Compra` | Retenciones de facturas de compra |
| `list_cuentas_contables` | `Cuentas Contables` | Plan de cuentas (carga manual) |
| `list_items_products` | `Items` | Catálogo de productos (carga manual) |
| `list_contactos` | `Contactos` | Contactos/clientes/proveedores (histórico) |

### Configuración de cargas históricas
| Variable | Valor por defecto | Descripción |
|---|---|---|
| `FECHA_INICIO` | `2024-01-01` | Fecha inicial para los scripts de `historicos/*` (formato `YYYY-MM-DD`). |
| `FECHA_FIN` | Fecha actual | Fecha final para esos mismos scripts. |
| `CONTACTOS_LIMITE_PRUEBA` | `0` (sin límite) | Si es mayor a 0, `contactos_historico.py` solo procesa contactos con ID hasta ese número — útil para probar antes de correr la carga completa. |

### Ejemplo de `.env` (con valores ficticios)
```env
email=usuario@empresa.com
password=xxxxxxxxxxxxxxxxxxxx

tenant_id=00000000-0000-0000-0000-000000000000
client_id=00000000-0000-0000-0000-000000000000
client_secret=xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx
site_url=https://empresa.sharepoint.com/sites/Contabilidad

list_facturas=Facturas de Venta
list_items=Items Facturas Venta
list_pagos=Pagos
list_retenciones_facturas=Retenciones Facturas Venta
list_retenciones_sugeridas=Retenciones Sugerida Factura Venta
list_facturas_compra=Facturas de Compra
list_categorias_compra=Categorias Facturas Compra
list_retenciones_compra=Retenciones Facturas de Compra
list_cuentas_contables=Cuentas Contables
list_items_products=Items
list_contactos=Contactos
```

---

## 7. Diccionario de datos: qué campo de Alegra llega a qué columna de SharePoint

Las columnas de SharePoint aparecen aquí con su **nombre interno** (el que usa la API de Graph, con `_x0020_` representando espacios), que casi siempre es distinto al nombre visible en la interfaz de SharePoint. **Si alguien cambia el nombre interno de una columna (por ejemplo, borrándola y creándola de nuevo con el mismo nombre visible), el proceso deja de poder escribir en ella y hay que actualizar el código.**

### Lista de Facturas de Venta (`list_facturas`)
| Columna SharePoint | Origen (Alegra) |
|---|---|
| `Title` | ID de la factura en Alegra |
| `Fecha` | `date` |
| `Fecha_x0020_Vencimiento` | `dueDate` |
| `Numero_x0020_Factura` | `numberTemplate.fullNumber` |
| `Subtotal`, `Descuento`, `Impuestos`, `Total`, `Total_x0020_Pagado`, `Saldo` | campos homónimos de la factura |
| `Cliente_x0020_Nombre` | `client.name` |
| `Estado` | `status` |
| `ID_x0020_Centro_x0020_de_x0020_C` | `costCenter.id` |
| `Centro_x0020_de_x0020_Costos` | `costCenter.name` |

### Lista de Items de factura de venta (`list_items`)
| Columna SharePoint | Origen |
|---|---|
| Campo *lookup* a la factura (varios nombres posibles, ver nota abajo) | ID de SharePoint de la factura recién creada |
| `Title` | Número de factura |
| `Nombre`, `Precio`, `Cantidad`, `Descuento`, `Total` | datos del item |
| `ID_x0020_Factura` | ID de la factura en Alegra |
| `Impuestos` | suma de impuestos del item |

### Lista de Retenciones (aplicadas y sugeridas) de facturas de venta
| Columna SharePoint | Origen |
|---|---|
| Campo *lookup* a la factura | ID de SharePoint de la factura |
| `Title` | ID de la retención en Alegra |
| `Nombre`, `Porcentaje`, `Clave_x0020_Referencia`, `Base` | datos de la retención |
| `Monto` | monto aplicado (o sugerido, según la lista) |

### Lista de Pagos (`list_pagos`)
Campos comunes a todos los tipos de registro: `Title` (ID del pago), `Fecha`, `Numero_x0020_Pago`, `Numero_x0020_Interno`, `Monto_x0020_Total`, `Tipo_x0020_Pago`, `Metodo_x0020_Pago`, `Estado_x0020_Pago`, `Observaciones`, datos de cuenta bancaria (`Cuenta_x0020_Nombre`, `ID_x0020_Cuenta`, `Cuenta_x0020_Tipo`) y de cliente (`ID_x0020_Cliente`, `Nombre_x0020_Cliente`, `Identificacion_x0020_Cliente`), y el booleano `Anticipo`.

- Si **no** es un anticipo, además trae: `ID_x0020_Factura`, `Numero_x0020_Factura`, `Fecha_x0020_Factura` (solo si tiene valor), `Factura_x0020_Monto_x0020_Pagado`, `Total_x0020_Factura`, `Saldo_x0020_Factura`, y los campos de categoría (`Nombre_x0020_Categoria`, `Precio_x0020_Categoria`, `Cantidad_x0020_Categoria`, `Total_x0020_Categoria`, `Observaciones_x0020_Categoria`).
- Si **sí** es un anticipo (`Tipo_Registro = PAGO_CON_ANTICIPO`): `Nombre_x0020_Categoria` se llena siempre con el texto fijo `"Avances y anticipos recibidos"`, y se agregan `ID_x0020_Anticipo`, `Anticipo_x0020_Numero`, `Anticipo_x0020_Total_x0020_Factu`, `Anticipo_x0020_Total_x0020_Pagad`, `Anticipo_x0020_Saldo_x0020_Factu`, `Anticipo_x0020_Monto_x0020_Aplic`, y (si tienen valor) `Anticipo_x0020_Fecha` y `Anticipo_x0020_Fecha_x0020_Venci`.

### Lista de Facturas de Compra (`list_facturas_compra`)
`Title` (ID de la factura), `Fecha`, `Fecha_x0020_Vencimiento`, `Numero_x0020_Factura`, `Estado`, `Total`, `Total_x0020_Pagado`, `Saldo`, `Tipo_x0020_Factura`, `Observaciones`, `ID_x0020_Proveedor`, `Nombre_x0020_Proveedor`, `Identificacion_x0020_Proveedor`, `Nombre_x0020_Almacen`, `Centro_x0020_de_x0020_Costo`, `Codigo_x0020_Unico`, `Cantidad_x0020_Retenciones`, `Cantidad_x0020_Categorias`.

### Lista de Categorías de Facturas de Compra (`list_categorias_compra`)
Campo *lookup* a la factura, `Title` (número de factura), `Categoria_x0020_ID`, `Categoria_x0020_Nombre`, `Precio_x0020_Unitario`, `Cantidad`, `Descuento`, `Observaciones`, `Subtotal`, `Total_x0020_Categoria`, `Impuestos`.

### Lista de Retenciones de Facturas de Compra (`list_retenciones_compra`)
Campo *lookup* a la factura (`Factura_x0020_de_x0020_CompraLookupId`), `Title` (ID de retención), `Nombre`, `Monto`, `Porcentaje`, `Retencion_x0020_Tipo`, `Calculado_x0020_Por`, `Tipo_x0020_de_x0020_Cambio`, `Asumido_x0020_Por`.

### Lista de Cuentas Contables (`list_cuentas_contables`)
`Title` (ID Alegra), `ID_x0020_Global`, `Codigo`, `Nombre`, `Texto`, `Tipo_x0020_Cuenta_x0020_Contable`, `Estado`, `Bloqueado`, `Naturaleza`, `Uso`, `Mostrar_x0020_Saldo_x0020_por_x0`, `Descripcion` (opcional), `Regla_x0020_de_x0020_Categoria` (opcional), y un campo *lookup* al padre.

### Lista de Items/productos (`list_items_products`)
Solo `Title` (nombre del item), `Categoria`, `Precio_x0020_Principal`.

### Lista de Contactos (`list_contactos`)
`Title` (identificación/NIT), `IDAlegra`, `Nombre`, `Email`.

### Sobre los campos *lookup* (relaciones factura → items/retenciones)
SharePoint genera el nombre interno de una columna de tipo "búsqueda" (*lookup*) a partir del nombre que tenía la columna de origen **en el momento en que se creó**, y puede variar (`Factura_x0020_de_x0020_VentaLookupId`, `FacturadeVenta`, etc.) dependiendo de cómo haya quedado configurada la lista. Por eso el código **prueba varias variaciones del nombre del campo** hasta que una funciona, en vez de asumir un único nombre fijo. Si en algún momento se recrea una columna lookup en SharePoint, es probable que su nombre interno cambie y haya que agregar la nueva variación a las listas `lookup_variations` en el código (buscar ese texto en los archivos afectados).

---

## 8. Ejecución y despliegue

### 8.1 Entorno de desarrollo
```bash
python -m venv venv
venv\Scripts\activate          # Windows
pip install -r requirements.txt
```
Crear un archivo `.env` en la raíz con las variables descritas en la sección 6.

Ejecutar el proceso completo:
```bash
python main.py
```
Ejecutar un módulo individual (por ejemplo, para probar solo facturas de compra):
```bash
python -m egresos.facturas_compra
```

### 8.2 Generar el ejecutable (`.exe`)
El proyecto se empaqueta con **PyInstaller** usando `AlegraIngresos.spec`:
```bash
pyinstaller AlegraIngresos.spec
```
Esto genera `dist/AlegraIngresos.exe` (aplicación de consola, con el `.env` embebido dentro del ejecutable). **Cada vez que cambien credenciales, nombres de listas, o el propio código, hay que volver a generar el `.exe`** y reemplazar el que esté programado en la tarea automática.

### 8.3 Automatización recomendada
El `.exe` está pensado para programarse en el **Programador de tareas de Windows** con una ejecución diaria (por ejemplo, temprano en la mañana, para procesar los movimientos del día anterior). Se recomienda:
- Ejecutar solo **una vez al día** — como los scripts de facturas de venta y pagos no son idempotentes (ver sección 9), correr el proceso dos veces el mismo día duplicaría esos registros en SharePoint.
- Guardar la salida/errores de la tarea programada, además de los logs propios en `logs/`.
- Revisar periódicamente que la tarea programada siga activa y que la máquina/servidor donde corre esté encendida a esa hora.

---

## 9. Riesgos conocidos y deuda técnica

Para que quien continúe el proyecto no se sorprenda:

1. **No hay idempotencia en los scripts "diarios".** `facturas_venta.py` y `pagos_ingresos.py` no verifican si un registro ya existe antes de crearlo. Si el proceso corre dos veces el mismo día (o se reintenta manualmente tras un fallo parcial), se **duplican** facturas/pagos en SharePoint. `facturas_compra.py` sí es seguro de reejecutar porque trabaja por ID incremental.
2. **Sin reintentos ante rate limit (HTTP 429) en varios scripts.** `facturas_venta.py`, `pagos_ingresos.py` y `facturas_compra.py` no reintentan automáticamente si Alegra responde 429; simplemente registran el error y ese proceso falla ese día. Sí lo manejan `items.py`, `pagos_historico.py`, `facturas_ventas_historico.py` y `contactos_historico.py`.
3. **El sincronizador (`sincronizador_alegra_sharepoint.py`) recorre listas completas.** No usa filtros del lado del servidor (OData `$filter`) — descarga todos los ítems de las listas de Pagos y Facturas y filtra en Python. A medida que esas listas crezcan, el tiempo de ejecución aumentará. Si se vuelve lento, la primera optimización a evaluar es paginar con `$filter` o indexar las columnas usadas para filtrar en SharePoint.
4. **Estrategia "DELETE + CREATE" en vez de "UPDATE".** El sincronizador borra y vuelve a crear registros en lugar de actualizarlos. Esto es más simple de programar, pero implica una ventana breve en la que el registro no existe en SharePoint, y que cualquier vista/reporte que dependa del ID interno de SharePoint de ese ítem (por ejemplo, un lookup manual hecho por un usuario) se rompe, porque el ID cambia en cada reparación.
5. **Nombres de campos *lookup* frágiles.** Como se explica en la sección 7, el código prueba varias variaciones de nombre porque SharePoint no garantiza un nombre interno fijo para columnas de tipo búsqueda. Si se reconstruye una lista o columna, hay que verificar que alguna de las variaciones siga funcionando (o agregar una nueva).
6. **Credenciales en texto plano en `.env`**, embebidas dentro del `.exe`. Cualquiera con el archivo `.exe` puede, en teoría, extraer esas credenciales. Antes de compartir el ejecutable fuera del equipo de confianza, hay que tenerlo en cuenta.
7. **Los secretos de Azure AD (`client_secret`) expiran.** Hay que llevar control de la fecha de expiración en el Azure Portal (App Registrations → Certificados y secretos) y renovarlo antes de que caduque, actualizando el `.env` y regenerando el `.exe`.
8. **`items/items.py` sube muchos menos datos de los que procesa.** Se calcula inventario, impuestos, precios, etc., pero a SharePoint solo llegan `Title`, `Categoria` y `Precio_x0020_Principal`. Es una limitación de la lista de SharePoint actual (columnas no creadas), no del script — se puede ampliar fácilmente si se agregan columnas a la lista.
9. **`historicos/pagos_historico.py` no procesa anticipos**, a diferencia de `ingresos/pagos_ingresos.py`. Si se usa para rellenar un hueco de fechas, los anticipos de esos días no quedarán registrados y tocaría revisarlos aparte.
10. **Sin pruebas automatizadas.** No hay tests; toda validación se hace revisando los logs y los datos en SharePoint tras cada ejecución.

---

## 10. Logs y solución de problemas

- Cada script escribe su propio archivo en `logs/`, normalmente con el patrón `logs/<nombre_script>_<fecha>.log` (algunos por día, otros por ejecución con hora exacta). Los logs se abren en modo *append*, así que si un script corre varias veces el mismo día, el log de ese día acumula todas las corridas.
- Casi todos los scripts imprimen en consola solo un resumen final o errores críticos; el detalle completo (incluyendo cada factura/pago procesado) queda en el archivo de log.
- Errores típicos y su causa más probable:
  - `Credenciales de Alegra no encontradas` / `URL de SharePoint no encontrada`: falta una variable en `.env` o el `.exe` no encontró el `.env` embebido.
  - `Error: Faltan credenciales de Azure AD en .env` (lanzado por `SharePointConnector`): faltan `tenant_id`, `client_id` o `client_secret`.
  - `No se pudo obtener el ID de la lista <nombre>`: el nombre configurado en `.env` no coincide exactamente con el nombre visible de la lista en SharePoint, o el permiso de la app de Azure AD no alcanza a ver esa lista.
  - `Error HTTP 401/403` de Graph: token inválido o permisos insuficientes/no consentidos en la App Registration.
  - `Error HTTP 429` de Alegra: se alcanzó el límite de peticiones por minuto de la API; en los scripts que no reintentan automáticamente, simplemente se debe volver a correr el proceso.
  - `No se pudo subir item/retención con ningún campo lookup`: ninguna de las variaciones de nombre de columna *lookup* coincidió — ver sección 7 y 9 punto 5.

---

## 11. Lista de traspaso (checklist para quien reciba el proyecto)

Antes de que la persona actual se desvincule, se recomienda dejar resuelto:

- [ ] Copia segura del archivo `.env` actual (fuera de git), entregada por un canal seguro.
- [ ] Acceso administrativo a la App Registration de Azure AD (`client_id`) usada para `tenant_id`/`client_secret`: quién es el propietario, cuándo expira el secreto actual, y cómo generar uno nuevo.
- [ ] Confirmar que la cuenta de Alegra (`email`) usada por el proceso siga activa y no sea la cuenta personal de quien se va — idealmente migrar a un usuario/API token de servicio.
- [ ] Acceso al sitio de SharePoint (`site_url`) y a las listas involucradas, para quien vaya a dar soporte.
- [ ] Ubicación exacta del `.exe` en el equipo/servidor donde corre y configuración de la tarea programada en Windows (hora, usuario con el que corre, ruta del ejecutable).
- [ ] Acceso al repositorio de git del proyecto para el nuevo responsable.
- [ ] Revisar y decidir qué hacer con los archivos sin confirmar en git (`historicos/contactos_historico.py`, `historicos/debug_contactos_api.py`) antes de que se pierdan.
- [ ] Traspaso verbal/escrito de los últimos incidentes conocidos y de cualquier ajuste manual que se haga habitualmente en SharePoint (columnas, listas, permisos).
