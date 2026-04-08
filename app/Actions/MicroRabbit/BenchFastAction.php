<?php

namespace App\Actions\MicroRabbit;

use Azizdev\MicroRabbit\Attributes\ConsumeEvent;
use Illuminate\Support\Facades\Cache;

#[ConsumeEvent(routingKey: 'bench.fast', queue: 'bench_main', exchange: 'micro_events')]
class BenchFastAction
{
    public function handle(array $payload): array
    {
        $workload = (string) ($payload['workload'] ?? 'light');
        $sleepMs = max(0, (int) ($payload['sleep_ms'] ?? 0));
        if ($sleepMs > 0) {
            usleep($sleepMs * 1000);
        }

        $raw = json_encode($payload, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES) ?: '{}';
        $sink = $raw;

        switch ($workload) {
            case 'io':
                usleep(2000);
                break;
            case 'medium':
                for ($i = 0; $i < 200; $i++) {
                    $sink = hash('sha256', $sink.$i, false);
                }
                break;
            case 'heavy':
                for ($i = 0; $i < 1200; $i++) {
                    $sink = hash('sha256', $sink.$i, false);
                }
                break;
            case 'mixed':
                for ($i = 0; $i < 300; $i++) {
                    $sink = hash('sha256', $sink.$i, false);
                }
                usleep(1000);
                break;
            case 'light':
            default:
                break;
        }

        Cache::increment('bench:fast:processed');
        Cache::increment("bench:workload:{$workload}:processed");

        return [
            'ok' => true,
            'type' => 'fast',
            'workload' => $workload,
            'sink' => strlen($sink),
            'processed_at' => now()->toIso8601String(),
        ];
    }
}
