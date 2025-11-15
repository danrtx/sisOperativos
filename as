Proyecto Final - creación de un sistema distribuido con Rabbit Ma y Apache Kafka y docker

4 Ejercicio. Proyecto: Plataforma de Votación de Alta Disponibilidad


Resumen del Proyecto

Este proyecto consiste en diseñar e implementar un sistema de votación en vivo, distribuido y de alta complejidad, similar al de un reality show. El sistema debe ser capaz de ingerir un flujo masivo de votos, pero con dos restricciones críticas:

Validación de Votantes: Solo los usuarios "elegibles" pueden votar.
Unicidad del Voto: Cada usuario elegible solo puede votar una vez (se considera su último voto).
Para lograr esto, la arquitectura utilizará Kafka no solo como un bus de eventos, sino también como una fuente de verdad  para mantener el estado de quiénes son los votantes elegibles (un patrón KTable). RabbitMQ se utilizará para la validación síncrona (RPC) y para la distribución en tiempo real (Fanout/Topic) de los resultados a los dashboards.


Objetivos de Aprendizaje 

Diseño Híbrido: Justificar y defender el uso de Kafka para el registro de estado y RabbitMQ para la mensajería de acciones (RPC y Fanout).
Kafka (KTable): Implementar y consumir un topic compactado (compacted topic) como una base de datos en memoria (KTable) para almacenar el estado de los "votantes elegibles".
Kafka (Procesamiento Stateful): Implementar múltiples consumidores con estado que analizan el mismo flujo de datos para diferentes propósitos (conteo global, conteo regional, detección de fraude).
Kafka (De-duplicación): Usar un segundo topic compactado y el particionamiento por clave (key) como un mecanismo de negocio para de-duplicar votos (garantizar un voto por usuario).
RabbitMQ (RPC): Implementar el patrón Remote Procedure Call (RPC) para realizar una validación de usuario síncrona antes de aceptar un voto.
RabbitMQ (Enrutamiento): Diseñar una topología de exchanges (Fanout y Topic) para distribuir diferentes tipos de datos (resultados globales vs. regionales).
Docker Compose: Orquestar una arquitectura compleja de aproximadamente 11 servicios (contenedores) que dependen entre sí.
 

Arquitectura del Sistema

La arquitectura es un modelo híbrido:

Kafka (Fuente de Verdad y Log): Kafka se utiliza como el "Sistema de Registro" (System of Record). Almacena la verdad fundamental: 1) Quién está elegible para votar (Topic eligible_voters) y 2) Cuál fue el último voto de cada usuario (Topic raw_votes).
RabbitMQ (Bus de Acciones y Tareas): RabbitMQ se utiliza como el "Sistema de Acciones" (System of Action). Maneja tareas inmediatas que requieren una respuesta (RPC de validación) y la distribución rápida de resultados a los dashboards.
 

Microservicios (Componentes)

El sistema se compone de los siguientes microservicios, orquestados por Docker Compose:

voter_registration_service (Servicio de Arranque):
Propósito: Poblar la "base de datos" de votantes.
Input: Un archivo voters.json local.
Output: Publica cada user_id válido en el topic de Kafka eligible_voters (configurado como compactado), usando el user_id como key.
user_validation_service (El Híbrido - KTable + RPC):
Propósito: Validar si un usuario puede votar.
Input 1 (Kafka): Al arrancar, consume todo el topic eligible_voters (fromBeginning: true) y construye un Set en memoria con todos los user_id válidos.
Input 2 (RabbitMQ): Actúa como un Servidor RPC, escuchando en la cola user_validation_queue.
Output (RabbitMQ): Al recibir un user_id por RPC, consulta su Set en memoria y devuelve "valido" o "invalido" a la cola de respuesta (reply-to).
voting_api (El Gateway):
Propósito: Es la puerta de entrada pública para los votos.
Input: Una petición HTTP POST /vote con { "user_id": "...", "candidate_id": "A", "region": "Norte", "ip_address": "..." }.
Output 1 (RabbitMQ): Actúa como Cliente RPC. Envía el user_id al user_validation_service y espera la respuesta.
Output 2 (Kafka): Si el RPC responde "valido", publica el voto completo en el topic raw_votes, usando el user_id como key. (Este topic también debe ser compactado).
vote_processor (Contador Global - Stateful):
Propósito: Calcular el conteo total de votos.
Input: Consume del topic compactado raw_votes. (Gracias a la compactación, solo recibe el último voto de cada usuario).
Output: Cada 1 segundo (setInterval), publica el conteo global (ej. {"A": 500, "B": 450}) en un Exchange Fanout de RabbitMQ llamado live_results_global.
regional_rollup_service (Contador Regional - Stateful):
Propósito: Calcular el conteo de votos desglosado por región.
Input: Consume del topic compactado raw_votes (con su propio groupId).
Lógica: Mantiene un Map anidado (region -> candidate -> count).
Output: Cada 5 segundos, publica los resultados por región en un Topic Exchange de RabbitMQ (live_results_regional) usando routing keys (ej. results.norte, results.sur).
bot_detector_service (Anti-Fraude - Stateful):
Propósito: Detectar ataques de bots (múltiples usuarios desde una misma IP).
Input: Consume del topic raw_votes (con su propio groupId).
Lógica: Mantiene un Map (ip_address -> Set<user_id>). Si detecta que una IP vota con más de 5 user_id en 1 minuto, identifica un ataque.
Output: Publica una alerta en un topic de Kafka security_alerts.
analytics_archiver (Auditoría):
Propósito: Crear un historial de auditoría.
Input: Consume del topic raw_votes.
Output: (Simulado) Imprime cada voto en la consola. En un sistema real, lo guardaría en un data lake (S3, etc.).
global_dashboard_worker (UI Global):
Propósito: Servir el dashboard global. Crear una dashboard .html
Input: Consume del Exchange Fanout de RabbitMQ live_results_global.
Output: Envía los conteos a los clientes web (el dashboard.html) vía WebSocket.
regional_dashboard_worker (UI Regional):
Propósito: Servir el dashboard regional. Crear una dashboard .html
Input: Consume del Topic Exchange de RabbitMQ live_results_regional (suscrito a results.*).
Output: Envía los conteos regionales al dashboard.html vía WebSocket.
 

Flujo de Datos (Paso a Paso)

Fase 0: Arranque del Sistema

(Una vez) voter_registration_service lee voters.json y publica "ana", "juan", "pedro" en el topic compactado eligible_voters.
user_validation_service consume este topic y construye su estado en memoria: validVoters = new Set(["ana", "juan", "pedro"]). Ahora está listo para recibir RPCs.
Fase 1: El Voto (Validación y Aceptación)

Un usuario ("ana") envía un POST /vote al voting_api.
voting_api pausa la petición.
voting_api envía un mensaje RPC (RabbitMQ) a user_validation_queue con {"user_id": "ana"} y un correlation_id.
user_validation_service recibe el RPC, consulta su Set en memoria (validVoters.has("ana")), y responde "valido" a la cola de respuesta.
voting_api recibe la respuesta "valido", despausa la petición.
voting_api publica el voto ({... "user_id": "ana", "region": "Norte" ...}) en el topic raw_votes, usando "ana" como key.
voting_api responde HTTP 200 (OK) al usuario.
Fase 2: Procesamiento (El Fan-out de Kafka)

El voto de "ana" ahora existe en el topic raw_votes. Inmediatamente y en paralelo, es consumido por 3 servicios:

analytics_archiver lo lee y lo imprime en consola.
bot_detector_service lo lee y actualiza su Map de IPs (sin encontrar fraude).
Kafka (Compactación) procesa el voto. Si "ana" vuelve a votar, este mensaje sobrescribirá al anterior.
Fase 3: Agregación (Post-Compactación)

Los consumidores que leen el topic compactado ahora ven el voto único de "ana":

vote_processor actualiza su contador global (Map.set("A", 1)).
regional_rollup_service actualiza su contador regional (Map.set("Norte", {"A": 1})).
Fase 4: Distribución (El Fan-out de RabbitMQ)

Un segundo después, vote_processor publica el conteo global ({"A": 1, ...}) en el Exchange Fanout live_results_global.
global_dashboard_worker lo recibe y lo envía por WebSocket al dashboard.
Cinco segundos después, regional_rollup_service publica {"A": 1, ...} en el Topic Exchange live_results_regional con la routing key results.norte.
regional_dashboard_worker lo recibe y lo envía por WebSocket al dashboard regional.