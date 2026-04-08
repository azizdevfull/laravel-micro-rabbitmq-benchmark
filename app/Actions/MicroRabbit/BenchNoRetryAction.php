<?php

namespace App\Actions\MicroRabbit;

use Azizdev\MicroRabbit\Attributes\ConsumeEvent;
use Azizdev\MicroRabbit\Attributes\MicroConfig;
use Azizdev\MicroRabbit\Exceptions\DoNotRetryException;
use Illuminate\Support\Facades\Cache;

#[ConsumeEvent(routingKey: 'bench.no_retry', queue: 'bench_main', exchange: 'micro_events')]
#[MicroConfig(tries: 5, delayMs: 250, retry: true)]
class BenchNoRetryAction
{
    public function handle(array $payload): array
    {
        $jobId = (string) ($payload['job_id'] ?? 'no-retry-default');
        $attemptKey = "bench:no-retry:attempts:{$jobId}";
        $attempt = (int) Cache::increment($attemptKey);

        if ($attempt === 1) {
            throw new DoNotRetryException("Intentional non-retryable failure for {$jobId}");
        }

        Cache::increment('bench:no-retry:processed');

        return [
            'ok' => true,
            'job_id' => $jobId,
            'attempt' => $attempt,
        ];
    }
}
