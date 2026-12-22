# Reporte diario de horas de Tessa en Microsoft Teams

El DAG `tessa_teams_daily_report` se programa de lunes a viernes a las 11:00
(huso America/Argentina/Buenos_Aires), sin catchup y pausado al crearse.
Los lunes se consulta el viernes anterior; los demás días, el día calendario
anterior. Esta primera versión considera días hábiles de lunes a viernes,
sin calendario de feriados.

## Datos y criterio

Lee los dos parquets finales del DAG `transito_dag`:

* `/data/transito/activity_reviewers_detail.parquet`: auditores presentes en el
  selector de Tessa para el año y mes de la fecha reportada; ya contiene el filtro
  UNLaM aplicado por DataProcessor. También se suma `Total` (la métrica
  Total Fiscalizadas de Tessa) por auditor y por fecha, sin filtro de municipio,
  cámara ni nivel. Se discrimina por `Tipo de Cámara`: Semaforos, Luces,
  Patentes y Otros si existiera una categoría no reconocida. La suma de estos
  tipos coincide con el total fiscalizado. Para Semaforos se muestran además
  las sumas de `Aceptadas` y `Rechazadas`, exclusivamente de ese tipo de cámara.
* `/data/transito/review_time_detail.parquet`: suma por auditor y fecha de
  `Total (en horas)` sin filtro de municipio, cámara ni nivel. No vuelve a limpiar
  ni deduplicar los datos procesados.

Se muestran exclusivamente auditores con actividad individual (suma diaria de
`Total` mayor que cero), incluso si trabajaron en más de un municipio.
Los que tengan actividad pero no registros de tiempo aparecen como "Sin registro",
no como cero horas. Si no hay actividad individual para ningún auditor o falta
el día completo en alguna fuente, no se publica. El mensaje no tiene métricas generales.
En cada tarjeta se muestra el nombre, el tiempo diario, la cantidad fiscalizada
y el desglose por tipo, en orden alfabético por nombre; no se afirma que sea tiempo de
presencia laboral. Para evitar problemas de visualización, solo los textos
mostrados se normalizan sin tildes; los nombres originales se usan en los cruces.
Entre los auditores incluidos, el tiempo registrado menor se destaca en rojo (🔴),
los dos siguientes en naranja (🟠), y todos los demás en verde (🟢), con desempate
alfabético. Los auditores sin registro de tiempo no participan en ese ranking
y conservan su etiqueta "Sin registro"; un cero explícito sí cuenta como valor
registrado si el auditor tuvo fiscalizaciones. Los colores de
Adaptive Cards dependen del tema de Teams; los emojis complementan la distinción.
El listado completo se muestra dentro de Teams. Si excede el límite de tamaño,
se envían múltiples adjuntos Adaptive Card en una sola solicitud al webhook,
que la plantilla For each publica por separado, sin truncar auditores. El botón
Consultar Tessa aparece al final de la última tarjeta; el ranking se determina
globalmente, antes de dividir en tarjetas.

## Probar antes de habilitar

1. Instalar ambos archivos Python en el mismo lugar que `transito_dag.py`.
   El directorio de DAGs debe contener `aset/transito/`, como en el despliegue
   habitual de DataProcessor. El worker debe poder leer los dos parquets.
2. Verificar que Airflow muestre el nuevo DAG y que no haya errores de importación.
   Está pausado de forma predeterminada.
3. En Airflow, ejecutar el DAG manualmente con una configuración como
   `{"report_date": "2026-12-21"}` (elegir una fecha disponible). Sin configuración,
   elige el día hábil anterior. Mantener deshabilitado el envío.
4. Inspeccionar el archivo de vista previa que deja el worker en
   `/data/transito/teams_reports/auditores_YYYY-MM-DD.json`. Es el payload de una
   Adaptive Card para Teams. El log solo informa su ubicación y la cantidad de
   auditores. Comparar los valores con el heatmap de Tessa.

Los datos locales deben actualizarse vía el pipeline antes del reporte.
Para un despliegue donde el directorio es distinto, configurar
`tessa_report_data_dir` con la ruta donde el worker lee los mismos parquets.
No se ha implementado una descarga nueva desde S3; si los parquets solo existen en
S3, primero hay que asegurar que estén disponibles en el worker.

### Vista previa directa, sin el DAG de Teams

Dentro de un worker con los parquets actualizados, ejecutar:

```bash
python teams_report.py --report-date 2026-12-21 --output /tmp/tessa_teams_preview.json
```

Sin `--report-date` toma el día hábil anterior automáticamente. Sin `--output`
emite el JSON por stdout. La vista previa no realiza solicitudes HTTP.
Para una revisión histórica explícita se puede usar `--allow-stale` (solo vista
previa); no omite la comprobación de que la fecha exista en ambas fuentes.

## Conexión y envío

1. En el canal de Microsoft Teams, abrir **Workflows** (Flujos de trabajo) e
   iniciar un flujo desde una plantilla de webhook para publicar en un canal.
   El trigger debe aceptar la solicitud HTTP de DataProcessor. La acción debe
   publicar la Adaptive Card en el equipo/canal elegidos.
2. Copiar la URL de Workflows en un almacén seguro (por ejemplo una Variable de
   Airflow). No guardar esa URL en Git, ni ponerla en comandos ni capturas.
3. Configurar las Variables de Airflow:

   | Variable | Valor |
   |---|---|
   | `tessa_teams_webhook_secret` | URL secreta del webhook de Workflows |
   | `tessa_teams_send_enabled` | `false` mientras se prueba; `true` al activar |
   | `tessa_report_data_dir` | Opcional; por defecto `/data/transito` |

4. Hacer una prueba de envío controlada (en un canal de prueba si es posible),
   con envío habilitado y configuración de ejecución manual
   `{"publish": true}`. Solo permite el día hábil anterior y no publica los fines
   de semana. Comprobar tanto la ejecución de Workflows como la tarjeta en Teams.
5. Despausar el DAG para activar el calendario normal una vez verificado.

Un envío no se habilita por despausar el DAG solamente: además necesita la
variable booleana y la URL secreta. Las ejecuciones manuales son vistas previas
salvo que incluyan explícitamente `"publish": true`.

## Controles

No se publican datos si falta la fecha objetivo en cualquiera de los dos parquets
o si su última modificación tiene más de 3 horas. Esto evita reportar como
ausencias retrasos o fallas del pipeline. Los reportes pasados siguen disponibles
en modo vista previa.

Se utiliza un marcador por fecha en `teams_reports` para evitar envíos repetidos;
no se vuelve a intentar automáticamente si hay una respuesta ambigua, un timeout o
un error HTTP. Consultar el historial del flujo y el canal antes de retirar un
marcador para autorizar otro intento. Mantener el directorio en almacenamiento
persistente y compartido por el worker. Una respuesta HTTP 2xx implica que
Workflows aceptó la solicitud, no confirma que el mensaje ya apareció en Teams.

## Pruebas

Desde la raíz, con pandas instalado:

```bash
python -m unittest discover -s tests -p test_teams_report.py -v
```

Las pruebas de envío usan un cliente HTTP simulado; no requieren una URL real.
