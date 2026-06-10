# Trancode

Serveur Go de streaming caméras : signaling WebRTC + transcodage H.265 → H.264.
Les clients (iOS, web) regardent les caméras Hikvision en WebRTC natif, sans
plugin ni HLS.

## Architecture

```
Caméras Hikvision (RTSP, H.265 main / H.264 sub)
      |  pull RTSP (gortsplib)
      v
+--------------+      wss:// (1 connexion multiplexée)      +----------------------+
|   Pi Relay   | ------------------------------------------>|   Serveur trancode   |
| cmd/relay    |      [1B index][paquet RTP brut]            | - ingest WS          |
| 2 flux/cam   |                                             | - transcode H.265 →  |
| (main + sub) |                                             |   H.264 (ffmpeg)     |
+--------------+                                             | - signaling WebRTC   |
                                                              +----------+-----------+
                                                                         | DTLS-SRTP (UDP 60000)
                                                                         v
                                                              +----------------------+
                                                              |  Clients iOS / Web   |
                                                              |  (recvonly A+V)      |
                                                              +----------------------+
```

- **Dual stream** : chaque caméra expose main (1080p/4K, H.265) + sub (720p, H.264).
- **Auto-détection codec** : le relay détecte H.264/H.265 depuis le SDP RTSP.
- **H.264 passthrough** : les flux déjà H.264 traversent sans ré-encodage.
- **H.265 transcodé** : ffmpeg (libx264 ultrafast, Constrained Baseline 3.1,
  `profile-level-id=42e01f`) — universellement décodable par les stacks WebRTC,
  et GPU-ready (`libx264` → `h264_nvenc` quand un GPU sera disponible).
- **Audio** : PCMU (G.711 µ-law) forwardé tel quel quand la caméra l'expose
  (visiophones).
- Le backend métier ne fait que proxyer le signaling (offer → answer) avec
  auth ; il n'est **jamais** dans le data plane média.

## Composants

| Binaire | Rôle |
|---------|------|
| `cmd/server` | Serveur central : API REST, ingest WS, transcodage, signaling WebRTC |
| `cmd/relay` | Relay Pi : pull RTSP, forward RTP sur WSS multiplexée, watchdog sessions mortes |
| `cmd/consumer` | Outil dev : WS → depacketize → Annex-B → stdout (pipe ffplay) |
| `cmd/bench` | Bench latence WS RTT (p50/p95/p99/jitter) |
| `cmd/wstest` | Test d'intégration WS |

## Démarrage rapide

### 1. Serveur

```bash
# Générer cert TLS dev
mkdir -p certs
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 \
  -keyout certs/key.pem -out certs/cert.pem -days 365 -nodes \
  -subj "/CN=trancode-dev"

# Lancer (le token est obligatoire ; --insecure-no-auth pour s'en passer en dev)
go run ./cmd/server --addr :8443 --token "$(openssl rand -hex 24)" \
  --tls-cert certs/cert.pem --tls-key certs/key.pem \
  --webrtc-public-ips 192.168.1.50 --enable-test-pages
```

Ou avec Docker (AUTH_TOKEN **doit** être défini, compose refuse sinon) :
```bash
echo "AUTH_TOKEN=$(openssl rand -hex 24)" > .env
docker compose up -d
curl -ks https://localhost:8443/health   # → {"status":"ok"}
```

### 2. Enregistrer une caméra

```bash
curl -k -X POST https://localhost:8443/api/cameras \
  -H "Authorization: Bearer $AUTH_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "id": "cam1",
    "name": "Entree",
    "site_id": "maison1",
    "main_url": "rtsp://user:pass@192.168.1.10/Streaming/Channels/101",
    "sub_url": "rtsp://user:pass@192.168.1.10/Streaming/Channels/102"
  }'
```

`POST /api/cameras` est un **upsert** : re-POSTer le même `id` met à jour les
URLs (rotation de mot de passe, changement d'IP). Le store est **persistant**
(`--store-path`, JSON sur disque) et survit aux restarts. Les URLs doivent
être en `rtsp://` ou `rtsps://`.

### 3. Relay (Pi)

```bash
go run ./cmd/relay \
  --server wss://serveur:8443 \
  --site-id maison1 \
  --token "$AUTH_TOKEN" \
  --server-ca certs/cert.pem
```

Le relay re-synchronise la liste des caméras toutes les 10 s (reconcile) et
détecte les sessions RTSP mortes par watchdog (20 s sans paquet → teardown,
re-add au reconcile suivant).

### 4. Regarder un flux

En WebRTC (la page de test, à activer avec `--enable-test-pages` — dev
uniquement) : `https://serveur:8443/test/index.html`

Le signaling se fait par `POST /api/webrtc/{camera_id}/{stream}` avec l'offer
SDP en JSON `{"sdp": "..."}`, réponse `{"sdp": "..."}` (answer, non-trickle).
Le média sort en DTLS-SRTP sur le port UDP 60000 (ICE-UDP mux).

En dev, le consumer CLI lit le flux brut côté ingest :
```bash
go run ./cmd/consumer --server wss://serveur:8443 --camera cam1 --stream sub \
  --token "$AUTH_TOKEN" --tls-skip-verify | ffplay -f h264 -probesize 32 -analyzeduration 0 -
```

## API REST

| Méthode | Path | Auth | Description |
|---------|------|------|-------------|
| `GET` | `/health` | non | Liveness (healthcheck Docker / deploy) |
| `POST` | `/api/cameras` | oui | Enregistre/met à jour une caméra (upsert) |
| `GET` | `/api/cameras` | oui | Liste les caméras (`?site_id=` pour filtrer) |
| `GET` | `/api/cameras/{id}` | oui | Détail d'une caméra |
| `DELETE` | `/api/cameras/{id}` | oui | Supprime une caméra |
| `POST` | `/api/webrtc/{camera_id}/{stream}` | oui | Signaling WebRTC (offer → answer) |
| `GET` | `/api/openapi.yaml` | non | Spec OpenAPI |

Auth : `Authorization: Bearer {token}`. Spec complète : `api/openapi.yaml`.

## Protocole WebSocket ingest (relay → serveur)

- **1 connexion** par relay, multiplexée par index (1 byte)
- Messages texte : `hello`, `stream_start` (codec + SPS/PPS/VPS base64), `stream_stop`
- Messages binaires : `[index][paquet RTP]`
- Liveness : ping/pong des deux côtés (10 s / 30 s) — une connexion half-open
  est détectée en ≤ 30 s

## Build & tests

```bash
go build ./...
go test -race ./...
docker compose build
```

La CI GitLab (`.gitlab-ci.yml`) rejoue vet + gofmt, tests `-race`,
govulncheck et le build des deux images sur chaque MR.

## Dépendances

- [gortsplib v5](https://github.com/bluenviron/gortsplib) — client RTSP
- [pion/webrtc v4](https://github.com/pion/webrtc) — stack WebRTC (signaling, DTLS-SRTP, ICE-UDP mux)
- [gorilla/websocket](https://github.com/gorilla/websocket) — WebSocket
- [pion/rtp](https://github.com/pion/rtp) — parsing/depacketizing RTP
- ffmpeg (subprocess) — transcodage HEVC → H.264

## Structure

```
cmd/
  server/       Serveur central
  relay/        Relay Pi
  consumer/     Outil dev (stdout → ffplay)
  bench/        Bench latence WS
  wstest/       Test d'intégration WS
internal/
  proto/        Types partagés (Camera, messages WS)
  server/       Store, API, ingest, registry de tracks, WebRTC, KeyframeTrack
  relay/        StreamReader RTSP (watchdog), orchestrateur relay
  transcoder/   Pipeline ffmpeg HEVC → H.264 RTP
  logging/      Rotation quotidienne des logs
```
