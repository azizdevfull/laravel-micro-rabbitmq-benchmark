<?php

namespace App\Actions\MicroRabbit;

use Azizdev\MicroRabbit\Attributes\ConsumeEvent;
use Illuminate\Support\Facades\Cache;

#[ConsumeEvent(routingKey: 'bench.rpc', queue: 'bench_rpc', exchange: 'micro_events')]
class BenchRpcAction
{
    public function handle(array $payload): array
    {
        Cache::increment('bench:rpc:processed');

        return [
            'ok' => true,
            'echo' => $payload,
            'processed_at' => now()->toIso8601String(),
        ];
    }
}
