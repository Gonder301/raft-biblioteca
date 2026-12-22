# Almacén clave-valor replicado con Raft + servicio de préstamos bibliotecarios

[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/Gonder301/raft-biblioteca)

Proyecto del curso **Sistemas Distribuidos** (FISI, UNMSM), sección 3.
Autor: Andrés Abraham Guerrero Jaramillo (código 19200018). Docente: Rubén Gil Calvo.

Tres nodos guardan los mismos datos y se ponen de acuerdo con el algoritmo de
consenso **Raft**: eligen un líder, replican cada escritura y la confirman solo
cuando una mayoría (2 de 3) la guardó en disco. Si el líder se cae, los otros
eligen uno nuevo en unos 2 segundos y no se pierde ningún dato confirmado.
Encima corre un microservicio de **préstamos de biblioteca** que usa el
almacén y garantiza que un ejemplar nunca se presta a dos personas a la vez.

Todo está escrito en Python 3 con la biblioteca estándar (sin dependencias).

```
                 clientes (navegador, curl, kvcli.py, bench.py)
                       |                         |
                       v                         v
            +---------------------+     HTTP/JSON (API REST)
            |  biblioteca :8080   |------------+------------+
            | (sin estado, usa CAS)            |            |
            +---------------------+            v            v
                              +-----------+ +-----------+ +-----------+
                              |  n1 :8001 | |  n2 :8002 | |  n3 :8003 |
                              |  SEGUIDOR | |   LÍDER   | |  SEGUIDOR |
                              | log + KV  | | log + KV  | | log + KV  |
                              +-----------+ +-----------+ +-----------+
                                    ^   RequestVote / AppendEntries  ^
                                    +-------- (RPC HTTP/JSON) -------+
                              volumen datos_n1   datos_n2   datos_n3 (log en disco)
```

## Probar en Codespaces (sin instalar nada)

Se necesita una cuenta de GitHub. Todo corre en un contenedor en la nube, desde el navegador.

1. Presiona el botón **Open in GitHub Codespaces** de arriba y luego **Create codespace**.
2. Espera a que cargue (la primera vez tarda unos minutos). Al iniciar, el
   Codespace levanta solo los tres nodos y la biblioteca con `docker compose`.
3. En la terminal de abajo, revisa el estado del clúster; el líder tiene ★:
   ```bash
   python cliente/kvcli.py estado
   ```
4. Corre la demostración guiada. Se detiene en cada paso hasta presionar Enter:
   ```bash
   python scripts/demo.py
   ```
   Muestra la replicación, 10 préstamos simultáneos del mismo ejemplar, la
   caída del líder con `docker kill`, el regreso del nodo, una partición de red
   y una prueba de carga.
5. Para probar a mano, por ejemplo apagar el líder y ver la nueva elección:
   ```bash
   docker kill n2                       # usa el nodo que tenga ★
   python cliente/kvcli.py estado       # en unos segundos hay otro líder
   docker start n2                      # el nodo vuelve y se pone al día
   docker compose logs -f n1 n2 n3      # mensajes de votos y elecciones (Ctrl+C para salir)
   ```
6. Las 21 pruebas automáticas:
   ```bash
   python -m unittest discover -s tests -t . -v
   ```

La pestaña **Puertos** muestra 8001, 8002 y 8003 (los nodos) y 8080 (la
biblioteca). Si el clúster no aparece, levántalo con `docker compose up --build -d`.

## Requisitos

- Docker Desktop (Windows/macOS) o Docker Engine + Compose (Linux).
- Python 3.10 o más reciente en tu máquina, solo para el script de demo, el
  cliente de consola y las pruebas.

## Arranque rápido

```bash
docker compose up --build -d      # levanta n1, n2, n3 y biblioteca
python cliente/kvcli.py estado     # muestra quién es el líder (★)
python scripts/demo.py             # demostración guiada, paso a paso
docker compose down -v             # apaga todo y borra los datos
```

Para ver los mensajes de Raft en vivo (votos, elecciones, cambios de líder):

```bash
docker compose logs -f n1 n2 n3
```

## Demostración manual (para mostrar en vivo)

Los comandos usan `curl`. En PowerShell de Windows usa `curl.exe` y comillas
dobles escapadas, o usa `python cliente/kvcli.py`, que funciona igual en todos lados.

1. **Elección de líder**

   ```bash
   python cliente/kvcli.py estado
   ```

2. **Escribir en cualquier nodo y leer en otro** (el seguidor reenvía al líder)

   ```bash
   python cliente/kvcli.py --nodo http://localhost:8001 put curso "Sistemas Distribuidos"
   python cliente/kvcli.py --nodo http://localhost:8003 get curso
   python cliente/kvcli.py --nodo http://localhost:8002 get curso --stale   # lectura local
   ```

3. **Biblioteca: registrar un libro y prestarlo**

   ```bash
   curl -X POST localhost:8080/libros -H "Content-Type: application/json" \
        -d '{"isbn":"978-0132143011","titulo":"Distributed Systems","autor":"Coulouris","ejemplares":2}'
   curl -X POST localhost:8080/prestamos -H "Content-Type: application/json" \
        -d '{"ejemplar":"978-0132143011-1","usuario":"andres"}'
   curl localhost:8080/libros/978-0132143011
   ```

   Pedir el mismo ejemplar otra vez devuelve **409**: ya está prestado.

4. **Tumbar al líder**

   ```bash
   python cliente/kvcli.py estado          # anota quién es el líder, p. ej. n2
   docker kill n2
   python cliente/kvcli.py estado          # en ~2 s hay un líder nuevo
   python cliente/kvcli.py get curso       # el dato sigue ahí
   docker start n2                         # vuelve como seguidor y se pone al día
   ```

5. **Partición de red** (teorema CAP)

   ```bash
   docker network disconnect sd-proyecto_default n2   # aísla al líder
   # el líder aislado ya no puede confirmar escrituras (responde 503),
   # mientras la mayoría (n1, n3) elige otro líder y sigue atendiendo
   docker network connect sd-proyecto_default n2
   ```

6. **Prueba de carga**

   ```bash
   python cliente/bench.py --clientes 8 --ops 200 --lecturas 0.5
   ```

## API del almacén (cualquier nodo, puertos 8001-8003)

| Método | Ruta | Cuerpo | Qué hace |
|---|---|---|---|
| GET | `/kv/<clave>` | | Lectura linealizable (la confirma el líder con una mayoría) |
| GET | `/kv/<clave>?consistency=stale` | | Lectura local rápida, puede estar desactualizada |
| PUT | `/kv/<clave>` | `{"value": ...}` | Escribe (se confirma con mayoría) |
| DELETE | `/kv/<clave>` | | Borra |
| POST | `/kv/<clave>/cas` | `{"expected": ..., "value": ...}` | Compare-and-set: escribe solo si el valor actual es el esperado |
| GET | `/kv` | | Todas las claves |
| GET | `/status` | | Rol, término, líder, log, commit |
| POST | `/admin/partition` | `{"block": ["n2"]}` | Inyección de fallos: corta la red hacia esos nodos |
| POST | `/admin/heal` | | Restablece la red |

Las escrituras aceptan `client_id` y `seq` opcionales: si un cliente reintenta
el mismo pedido, no se aplica dos veces.

## API de la biblioteca (puerto 8080)

| Método | Ruta | Cuerpo | Respuesta |
|---|---|---|---|
| POST | `/libros` | `{"isbn","titulo","autor","ejemplares": n}` | 201, o 409 si ya existe |
| GET | `/libros/<isbn>` | | libro y estado de cada ejemplar |
| GET | `/ejemplares/<id>` | | estado del ejemplar |
| POST | `/prestamos` | `{"ejemplar","usuario"}` | 201, o 409 si ya está prestado |
| POST | `/devoluciones` | `{"ejemplar","usuario"}` | 200, o 409 si no lo tiene ese usuario |

## Pruebas automáticas

```bash
python -m unittest discover -s tests -t . -v
```

21 pruebas (unas 18 s): 8 unitarias (máquina de estados y persistencia) y 13 de
integración que levantan 3 procesos reales y prueban elección, replicación,
caída del líder, reingreso de un nodo, reinicio total, falta de quórum,
partición de red, concurrencia con CAS, reintentos sin duplicados y el
servicio de biblioteca. La salida de la última corrida está en
`docs/evidencias/pruebas.txt`.

## Estructura

```
kvraft/
  raft.py          consenso: elección de líder, replicación del log, confirmación
  statemachine.py  máquina de estados clave-valor (put, delete, cas, versiones, sesiones)
  storage.py       estado persistente: término, voto y log en disco (fsync)
  rpc.py           RPC sobre HTTP/JSON entre nodos, con inyección de fallos
  server.py        API REST del nodo y endpoints internos de Raft
  client.py        cliente con reintentos y reenvío entre nodos
biblioteca/app.py  microservicio de préstamos sobre el almacén
cliente/           kvcli.py (consola) y bench.py (prueba de carga)
scripts/           demo.py (demostración guiada) y experimentos.py (mediciones del informe)
tests/             pruebas unitarias y de integración
docs/              informe y evidencias (salidas de pruebas, demo y experimentos)
.devcontainer/     configuración para abrir el proyecto en GitHub Codespaces
```

## Configuración (variables de entorno de cada nodo)

| Variable | Por defecto | Significado |
|---|---|---|
| `NODE_ID` | n1 | Identificador del nodo |
| `PEERS` | | Otros nodos: `n2=http://n2:8000,n3=http://n3:8000` |
| `DATA_DIR` | ./data | Carpeta del log y metadatos |
| `ELECTION_MIN` / `ELECTION_MAX` | 1.5 / 3.0 s | Rango aleatorio del temporizador de elección |
| `HEARTBEAT` | 0.3 s | Intervalo de latidos del líder |
| `RPC_TIMEOUT` | 0.5 s | Tiempo máximo de una RPC entre nodos |
| `REQUEST_TIMEOUT` | 3.0 s | Tiempo máximo para confirmar un pedido de cliente |

## Referencia principal

D. Ongaro y J. Ousterhout, *In Search of an Understandable Consensus Algorithm
(Extended Version)*, USENIX ATC 2014. https://raft.github.io/raft.pdf
