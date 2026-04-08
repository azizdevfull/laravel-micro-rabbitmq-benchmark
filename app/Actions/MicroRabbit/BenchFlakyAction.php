<?php

namespace App\Actions\MicroRabbit;

use Azizdev\MicroRabbit\Attributes\ConsumeEvent;
use Azizdev\MicroRabbit\Attributes\MicroConfig;
use Illuminate\Support\Facades\Cache;
use RuntimeException;

#[ConsumeEvent(routingKey: 'bench.flaky', queue: 'bench_main', exchange: 'micro_events')]
#[MicroConfig(tries: 5, delayMs: 250, retry: true)]
class BenchFlakyAction
{
    public function handle(array $payload): array
    {
        $jobId = (string) ($payload['job_id'] ?? 'flaky-default');
        $failUntil = max(0, (int) ($payload['fail_until'] ?? 2));

        $attemptKey = "bench:flaky:attempts:{$jobId}";
        $attempt = (int) Cache::increment($attemptKey);

        if ($attempt <= $failUntil) {
            throw new RuntimeException("Intentional flaky failure on attempt {$attempt}");
        }

        Cache::increment('bench:flaky:processed');

        return [
            'ok' => true,
            'job_id' => $jobId,
            'attempt' => $attempt,
        ];
    }
}
