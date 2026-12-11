# Contrato de envio de mídia

`GatewaySendCommand.media` (`MediaPayload` em `internal/amqp/contracts.go`):

| Campo | Tipo | Uso |
|---|---|---|
| `url` | string | URL assinada da mídia |
| `mime` | string | tipo da mídia |
| `filename` | string, opcional | nome do arquivo |
| `voice`, `waveform`, `durationSeconds` | opcionais | nota de voz (áudio) |
| `gifPlayback` | bool, opcional | só com `type: "video"`: o WhatsApp mostra o vídeo como GIF (loop, sem som). Omitido = vídeo comum (comportamento anterior). |

Produtor: `sender-go packages/worker-core/src/outbox/enqueue-send.ts` (campo omitido quando falso).
