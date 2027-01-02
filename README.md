# Cluster Job Orchestrator

Orquestador de trabajos en clúster. El cliente declara cuántas instancias de una carga quiere, con qué recursos y dónde pueden ejecutarse; el orquestador compara continuamente ese objetivo con lo que observa y crea, detiene o reemplaza instancias para acercarlos, también cuando los procesos fallan o dejan de responder.

**Estado:** prototipo con Ray terminado ([cierre de la fase](Ray-Phase1/docs/PHASE1_SUMMARY.md)). La siguiente fase reimplementa el mismo comportamiento sin Ray.

## Estructura

```
Ray-Phase1/
  orchestrator/       dominio y controlador (no dependen de Ray)
  ray_runtime.py      capa Ray: el actor Ticker y la gestión de sus procesos
  experiments/        experimentos que se ejecutan a mano con Ray real
  tests/              pruebas unitarias, sin Ray
  docs/               arquitectura, contrato, mapa de dependencias y registros de experimentos
  requirements.txt
Go-Phase2/
  domain/             dominio: especificación, estados, transiciones, errores y reconciliación; su estado se replica y no guarda instantes de ningún reloj
  replication/        réplica del estado del controlador: máquina de estados determinista, sin red ni reloj propios
  replication/filestore/  estado de una réplica en disco: escritura atómica con fsync y cerrojo del directorio
  replication/node/   réplica en tiempo real: temporizadores y mensajes entre réplicas por HTTP con token
  cmd/controller/     programa del controlador: `init` y `run`
  agent/              agente de un nodo: latidos, arrendamiento, autodetención y órdenes; máquina de estados determinista
  replication/sim/    simulador determinista: red con pérdidas, retrasos, duplicados y particiones; caídas; agentes y procesos simulados; comprobación de invariantes
AI_USE.md             declaración de uso de asistentes de IA
```

## Documentación

| Documento | Contenido |
|---|---|
| [Arquitectura](Ray-Phase1/docs/ARCHITECTURE.md) | Componentes, componentes de Ray de los que dependen, dueño de cada estado y ciclo de control |
| [Contrato v1.1](Ray-Phase1/docs/CONTRACT.md) | Operaciones, especificación, estados, errores y garantías (congelado) |
| [Mapa de dependencias](Ray-Phase1/docs/DEPENDENCY_MAP.md) | Qué hace Ray por nosotros y qué tendrá que decidir la versión nativa |
| [Cierre de la fase Ray](Ray-Phase1/docs/PHASE1_SUMMARY.md) | Entregables, semántica de fallos observada y preguntas abiertas |
| [Escenarios](Ray-Phase1/docs/SCENARIOS.md) | Catálogo completo de escenarios de fallo: ejecutados y no aplicables, con su justificación |
| [F0](Ray-Phase1/docs/F0.md), [F1](Ray-Phase1/docs/F1.md), [caída de un nodo](Ray-Phase1/docs/F1_NODE.md), [F2](Ray-Phase1/docs/F2.md), [F3](Ray-Phase1/docs/F3.md), [F4](Ray-Phase1/docs/F4.md), [F7](Ray-Phase1/docs/F7.md), [F8](Ray-Phase1/docs/F8.md), [F9](Ray-Phase1/docs/F9.md), [F16](Ray-Phase1/docs/F16.md), [F17](Ray-Phase1/docs/F17.md) | Referencia normal, caída de un proceso, caída de un nodo, caída y reinicio del controlador, proceso que deja de responder, pérdida de respuestas de salud, pausa temporal, respuesta perdida, petición duplicada, sobrecarga y amplificación de reintentos, con su [evidencia](Ray-Phase1/docs/evidence/) |

## Requisitos

- **Pruebas unitarias:** Python 3.10 o posterior, en cualquier sistema. No necesitan Ray.
- **Experimentos:** Linux o WSL2 con Python 3.12 y **Ray 2.58.0** (`Ray-Phase1/requirements.txt`). Ray en Windows nativo no está soportado de forma estable.

## Pruebas unitarias

```sh
cd Ray-Phase1
python -m unittest discover -s tests -v
```

## Experimentos con Ray

Instalación, una sola vez, dentro de WSL2 o Linux:

```sh
python3 -m venv ~/.venvs/cluster-job-orchestrator
~/.venvs/cluster-job-orchestrator/bin/python -m pip install -r Ray-Phase1/requirements.txt
```

Ejecución, **siempre desde `Ray-Phase1/`** (los procesos de Ray importan `ray_runtime` desde ahí):

```sh
source ~/.venvs/cluster-job-orchestrator/bin/activate
cd Ray-Phase1
python experiments/two_instances.py               # dos instancias en procesos distintos
python experiments/scale_sequence.py              # objetivos 1 -> 3 -> 1 -> 0
python experiments/placement_check.py             # restricción de ubicación
python experiments/fault_recovery.py --fault crash   # un proceso muere
python experiments/fault_recovery.py --fault hang    # un proceso deja de responder
python experiments/node_failure.py                # cae un nodo entero y entra otro
python experiments/retry_amplification.py         # una carga que se cae al arrancar
python experiments/controller_restart.py          # el controlador cae y se reinicia
python experiments/message_loss.py --loss 0.3     # se pierden respuestas de salud
python experiments/temporary_stall.py             # un proceso deja de responder un tiempo y vuelve
python experiments/lost_response.py               # el cliente pierde la respuesta y reintenta
python experiments/duplicate_requests.py          # la misma petición llega dos veces
python experiments/overload.py                    # muchas más réplicas que CPU
```

Cada script imprime sus comprobaciones (`[OK]` o `[FAIL]`) y termina con código 1 si alguna falla. Con `--output` guarda los resultados en JSON y, donde existe, `--events` guarda el historial de eventos en JSONL. Entre ejecuciones conviene hacer `ray stop --force`.

**Antes de medir tiempos, comprueba el reloj de WSL.** Si el reloj de Windows está desincronizado, el de WSL salta (se observaron saltos de ±35 s) y Ray alarga las esperas mucho más allá de su plazo, lo que falsea los resultados. Sincroniza Windows (*Configuración → Hora e idioma → Sincronizar ahora*) y comprueba durante al menos dos minutos que `time.time()` y `time.monotonic()` avanzan igual.

## Controlador replicado (Go)

Requiere Go 1.27 o posterior y Linux o WSL2. Son cinco réplicas, cada una con su directorio de datos. Por ahora eligen líder y replican el estado; todavía no atienden operaciones de clientes.

```sh
cd Go-Phase2
go build -o /tmp/controller ./cmd/controller
export REPLICA_TOKEN=un-secreto-compartido
export CONTROLLER_ADDRS=1=127.0.0.1:8081,2=127.0.0.1:8082,3=127.0.0.1:8083,4=127.0.0.1:8084,5=127.0.0.1:8085
for i in 1 2 3 4 5; do
  mkdir -p /tmp/ctl/$i
  REPLICA_ID=$i DATA_DIR=/tmp/ctl/$i /tmp/controller init        # una sola vez, antes del primer arranque
  REPLICA_ID=$i DATA_DIR=/tmp/ctl/$i LISTEN_ADDR=127.0.0.1:808$i /tmp/controller run > /tmp/ctl/$i.log &
done
curl -H "Authorization: Bearer $REPLICA_TOKEN" http://127.0.0.1:8081/internal/status   # papel, término y versión de la réplica 1
```

`init` se niega a tocar un directorio que ya tiene estado. Una réplica que arranca sin haber pasado por `init` se trata como un disco perdido: no vota hasta que un líder le envía el estado. Es una protección adicional, no parte de la garantía: la réplica ha olvidado su voto, así que no hay que borrar discos a propósito. Si una escritura en disco falla, el proceso termina sin responder. El resto de variables está en `cmd/controller/config.go`.

Las pruebas de `cmd/controller` arrancan cinco procesos reales, matan al líder con `SIGKILL`, lo congelan y comprueban el relevo. Matar procesos no prueba la resistencia a un corte de corriente.

## Simulador de la replicación (Go)

Requiere Go 1.27 o posterior. El simulador no necesita Docker ni red: cinco réplicas, la red, los discos y el reloj son simulados, y cada ejecución queda determinada por su semilla.

```sh
cd Go-Phase2
go test ./...                                           # todas las pruebas: 200 semillas por perfil de fallos y, en Linux, también procesos reales en puertos locales
go test ./replication/sim/ -seeds 5000 -timeout 30m -v  # más semillas
```

El perfil con agentes (`AgentOptions`) añade tres agentes con dos CPU cada uno y un trabajo cuyo objetivo cambian los clientes. Los agentes sufren caídas del contenedor, pausas (`docker pause`), aislamiento de las réplicas y relojes que se desvían hasta un 1 %, y sus procesos se cuelgan o se caen. Tras cada evento se comprueba además que un intento y su reemplazo nunca cuentan a la vez, que ningún proceso cuenta después de que un estado aceptado lo dé por terminado, que cada intento arranca como mucho una vez y solo si ya está aceptado, y que al final cuentan exactamente tantos procesos como pide el objetivo. El mismo perfil se ejecuta también con muertes lentas (una orden de matar a un proceso colgado tarda hasta 12 s en surtir efecto después de que despierta), y un perfil dirigido (`HangOptions`) abandona procesos colgados que despiertan antes de su plazo, para comprobar que un intento abandonado conserva su hueco hasta que se confirma su muerte. Otro perfil (`StuckStartOptions`) arranca procesos que nunca llegan a responder, para comprobar que se detienen y se reemplazan. En todos ellos se comprueba también que un líder no sigue dando por `RUNNING` los intentos de un agente que lleva un tiempo caído, ni coloca otros en él.

Tras cada evento se comprueban las invariantes: un líder por término como máximo, ningún cambio aceptado se pierde, el par `(state_term, version)` de cada disco nunca baja, ningún líder sustituido confirma una petición posterior a la elección de otro, ninguna operación se aplica dos veces, un voto por réplica y término, ningún éxito ni lectura sin mayoría, lecturas linealizables y progreso al final de la ejecución. Una prueba aparte reinicializa discos a propósito (fuera de la garantía) para comprobar que el comprobador lo detecta. Si una semilla falla, el mensaje indica la semilla y la invariante, y la ejecución se repite igual con `Run(DefaultOptions(semilla))`.
