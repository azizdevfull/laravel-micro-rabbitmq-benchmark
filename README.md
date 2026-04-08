# Laravel MicroRabbit Demo App

Bu loyiha `azizdevfull/laravel-micro-rabbitmq` kutubxonasini realga yaqin sharoitda funksional va bosim test qilish uchun demo app.

## Maqsad

- Kutubxona funksiyalari ishlashini tekshirish: publish, rpc, retry, dlq, outbox, health
- Turli workload ostida throughput va barqarorlikni o'lchash
- Productionga chiqishdan oldin safe-limitni aniqlash

## 1. O'rnatish

### 1.1 Local path repository (package hali publish bo'lmagan holat)

`composer.json` ichida:

```json
{
  "repositories": [
    {
      "type": "path",
      "url": "/home/azizdev/personal/laravel-micro-rabbitmq"
    }
  ],
  "require": {
    "azizdevfull/laravel-micro-rabbitmq": "dev-main"
  }
}
```

So'ng:

```bash
composer update azizdevfull/laravel-micro-rabbitmq --with-all-dependencies
php artisan vendor:publish --tag=micro-rabbitmq-config
php artisan vendor:publish --tag=micro-rabbit-migrations
php artisan migrate
```

### 1.2 Muhim `.env` tuning (benchmark uchun)

```env
CACHE_STORE=redis

MICRO_RABBITMQ_PREFETCH=20
MICRO_RABBITMQ_PUBLISH_CONFIRM_BATCH=50
MICRO_RABBITMQ_PUBLISH_CONFIRM_MAX_WAIT_MS=10
```

`CACHE_STORE=file` yoki `database` bo'lsa parallel worker testlarda lock contention tufayli natija keskin yomonlashadi.

## 2. Benchmark command

Asosiy command:

```bash
php artisan micro:demo:pressure \
  7600 \
  --step=7600 \
  --messages=5 \
  --rpc=10 \
  --timeout=30 \
  --consumers=10 \
  --outbox=20 \
  --outbox-workers=10 \
  --workload=light
```

### Parametrlar

- `max`: load maksimumi
- `step`: load qadam
- `messages`: har load birligiga nechta event
- `consumers`: `micro:consume` parallel process soni
- `outbox-workers`: `micro:outbox:work` parallel process soni
- `workload`: `light|medium|heavy|io|mixed`

Formulalar:

- `events = max * messages`
- Misol: `7600 * 5 = 38000 event`

## 3. Pass kriteriya

Har run uchun quyidagilar `PASS` bo'lishi kerak:

- `overall PASS`
- `ramp_status PASS`
- `publish_consume PASS`
- `rpc PASS`
- `retry_flow PASS`
- `retry_command_recovered PASS`
- `Outbox backlog: 0`
- `Outbox blocked: 0`
- `DLQ bench_main_failed: 0`
- `DLQ bench_rpc_failed: 0`
- `Publish timeout count (TTL oynasi): 0`

## 4. Real natijalar (2026-04-08)

Test muhiti:

- PHP 8.4.16
- Redis cache yoqilgan
- `consumers=10`, `outbox-workers=10`
- RabbitMQ lokal ulanish

### 4.1 Burst tests

| Scenario    | Events | Result         | Throughput (eps) |
| ----------- | -----: | -------------- | ---------------: |
| Light burst |   1000 | PASS           |             2749 |
| Light burst |   4000 | PASS (5/5 run) |     ~3034 - 3298 |
| Light burst |  38000 | PASS (5/5 run) |     ~2072 - 2315 |

Izoh:

- Bitta run'da `4000000 eps` kabi outlier chiqqan, bu timing o'lchov artefakti. Real diapazon yuqoridagi barqaror runlardan olinadi.

### 4.2 Workload matrix (realistik handler profillari, 38k burst)

| Workload         | Events | Result | Throughput (eps) |
| ---------------- | -----: | ------ | ---------------: |
| `light`          |  38000 | PASS   |             2019 |
| `medium` (CPU)   |  38000 | PASS   |             2031 |
| `heavy` (CPU)    |  38000 | PASS   |             1959 |
| `io` (latency)   |  38000 | PASS   |             1996 |
| `mixed` (CPU+IO) |  38000 | PASS   |             2000 |

Worst-case (eng yomon holat) throughput:

- `heavy` workload: `~1959 eps`
- Barcha workloadlarda `38k burst` muvaffaqiyatli o'tdi (`overall PASS`)

## 5. Nima ko'rsatdi

- Kutubxona funksional jihatdan barqaror ishladi (publish/rpc/retry/dlq/outbox/health hammasi pass).
- Outbox bottleneck topilmadi (`backlog=0`, `blocked=0`).
- Asosiy ta'sir qiluvchi faktor cache backend bo'ldi: Redis ishlatilganda parallel benchmark barqarorlashdi.
- Joriy tuning bilan `38k burst` real runlarda muvaffaqiyatli o'tdi.
- Eng yomon workloadda ham throughput `~1959 eps` bo'ldi.
- Operatsion headroom uchun tavsiya etilgan safe burst diapazoni: `30k-35k`.
- Maksimal sinovdan o'tgan burst: `38k`.

## 6. Qotib qolgandek ko'rinsa

Katta loadlarda command uzoq kutishi normal holat bo'lishi mumkin. Harness progress chiqaradi:

- `progress ramp.load...: x/y`
- `waiting target=... (budget=...s)`

Agar progress oshib borsa, jarayon ishlayapti.

## 7. Tezkor runbook

```bash
php artisan config:clear
php artisan cache:clear
php artisan micro:cache

php artisan micro:demo:pressure 7600 --step=7600 --messages=5 --rpc=10 --timeout=30 --consumers=10 --outbox=20 --outbox-workers=10 --workload=light
```

Qo'shimcha tekshiruv:

```bash
php artisan micro:health
```

Agar health toza va pressure summary `PASS` bo'lsa, bu konfiguratsiya productionga tayyor degan kuchli signal.
