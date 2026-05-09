# Trancode

Pipeline de streaming video Go : Pi 5 → Serveur. Remplace mediamtx/ffmpeg/mediasoup par un systeme maitrise de bout en bout.

## Architecture

```
Cameras IP (RTSP)
      |
      v
+--------------+     wss:// (1 connexion multiplexee)     +---------------+
|   Pi Relay   | -----------------------------------------|    Serveur    |
|              |   [1B index][RTP brut]                    |               |
| 2 streams/cam|                                          | Ingest + API  |
| (main + sub) |                                          | Watch fanout  |
+--------------+                                          +-------+-------+
                                                                  | wss://
                                                                  v
                                                          +---------------+
                                                          |  Consumers    |
                                                          | ffplay, app   |
                                                          +---------------+
```

- **Dual stream** : chaque camera expose main (1080p/4K, H.265) + sub (720p, H.264). Les deux sont streames.
- **Auto-detection codec** : le relay detecte H.264/H.265 depuis le SDP RTSP (pas de config manuelle).
- **Passthrough** : zero re-encodage, les paquets RTP traversent le serveur tels quels. Chiffre (TLS), latence minimale.

## Composants

| Binaire | Role |
|---------|------|
| `cmd/server` | Serveur central : API REST, WS ingest, WS watch, fichiers Annex-B |
| `cmd/relay` | Relay Pi : pull RTSP, forward RTP sur WSS multiplexe |
| `cmd/consumer` | Consumer CLI : WS -> depacketize -> Annex-B -> stdout (pipe ffplay) |
| `cmd/bench` | Bench latence WS RTT (p50/p95/p99/jitter) |

## Demarrage rapide

### 1. Serveur

```bash
# Generer cert TLS dev
mkdir -p certs
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -keyout certs/key.pem -out certs/cert.pem -days 365 -nodes \
  -subj "/CN=trancode-dev"

# Lancer
go run ./cmd/server --addr :8443 --token secret --output-dir ./output \
  --tls-cert certs/cert.pem --tls-key certs/key.pem
```

Ou avec Docker :
```bash
AUTH_TOKEN=secret docker compose up
```

### 2. Enregistrer une camera

```bash
curl -k -X POST https://localhost:8443/api/cameras \
  -H "Authorization: Bearer secret" \
  -H "Content-Type: application/json" \
  -d '{
    "id": "cam1",
    "name": "Entree",
    "site_id": "maison1",
    "main_url": "rtsp://user:pass@192.168.1.10/Streaming/Channels/101",
    "sub_url": "rtsp://user:pass@192.168.1.10/Streaming/Channels/102"
  }'
```

### 3. Relay (Pi 5)

```bash
go run ./cmd/relay \
  --server wss://serveur:8443 \
  --site-id maison1 \
  --token secret \
  --tls-skip-verify
```

### 4. Regarder un flux live

```bash
# Sub-stream H.264
go run ./cmd/consumer --server wss://serveur:8443 --camera cam1 --stream sub \
  --token secret --tls-skip-verify | ffplay -f h264 -probesize 32 -analyzeduration 0 -

# Main stream H.265
go run ./cmd/consumer --server wss://serveur:8443 --camera cam1 --stream main \
  --token secret --tls-skip-verify | ffplay -f hevc -probesize 32 -analyzeduration 0 -
```

### 5. Bench latence WS

```bash
go run ./cmd/bench --server wss://serveur:8443 --count 1000 --tls-skip-verify
```

## API REST

| Methode | Path | Description |
|---------|------|-------------|
| `POST` | `/api/cameras` | Enregistre une camera |
| `GET` | `/api/cameras` | Liste les cameras (`?site_id=` pour filtrer) |
| `GET` | `/api/cameras/{id}` | Detail d'une camera |
| `DELETE` | `/api/cameras/{id}` | Supprime une camera |

Auth : `Authorization: Bearer {token}`

## Protocole WebSocket

### Ingest (relay -> serveur)

- **1 connexion** par relay, multiplexee par index (1 byte)
- Messages texte : `hello`, `stream_start`, `stream_stop`
- Messages binaires : `[index][paquet RTP]`

### Watch (serveur -> consumer)

- `GET /ws/watch/{camera_id}/{stream}` (main ou sub)
- Message init : `stream_info` JSON (codec, SPS/PPS/VPS)
- Messages binaires : paquets RTP bruts (passthrough)

## Dependances

- [gortsplib v5](https://github.com/bluenviron/gortsplib) -- Client RTSP
- [gorilla/websocket](https://github.com/gorilla/websocket) -- WebSocket
- [pion/rtp](https://github.com/pion/rtp) -- Parsing/depacketizing RTP

## Structure

```
cmd/
  server/       Serveur central
  relay/        Relay Pi
  consumer/     Consumer CLI (stdout -> ffplay)
  bench/        Bench latence WS
  wstest/       Test d'integration WS
internal/
  proto/        Types partages (Camera, messages WS)
  server/       Store, API, ingest, watch, registry
  relay/        StreamReader RTSP, orchestrateur relay
```
