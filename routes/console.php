<?php

use App\Support\MicroRabbitPressureHarness;
use Illuminate\Foundation\Inspiring;
use Illuminate\Support\Facades\Artisan;

Artisan::command('inspire', function () {
    $this->comment(Inspiring::quote());
})->purpose('Display an inspiring quote');

Artisan::command('micro:demo:pressure {max=100} {--step=20} {--messages=10} {--rpc=20} {--timeout=30} {--outbox=50} {--consumers=1} {--outbox-workers=1} {--workload=light}', function () {
    $max = (int) $this->argument('max');
    $step = (int) $this->option('step');
    $messages = (int) $this->option('messages');
    $rpc = (int) $this->option('rpc');
    $timeout = (int) $this->option('timeout');
    $outbox = (int) $this->option('outbox');
    $consumers = (int) $this->option('consumers');
    $outboxWorkers = (int) $this->option('outbox-workers');
    $workload = (string) $this->option('workload');

    return app(MicroRabbitPressureHarness::class)->run(
        $this,
        $max,
        $step,
        $messages,
        $rpc,
        $timeout,
        $outbox,
        $consumers,
        $outboxWorkers,
        $workload
    );
})->purpose('Run end-to-end MicroRabbit functional checks + pressure ramp test');
