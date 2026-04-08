<?php

namespace App\Support;

use Azizdev\MicroRabbit\Facades\MicroRabbit;
use Azizdev\MicroRabbit\Services\RabbitMQConnection;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\Artisan;
use Illuminate\Support\Facades\Cache;
use Illuminate\Support\Facades\DB;
use RuntimeException;
use Symfony\Component\Process\Process;
use Throwable;

class MicroRabbitPressureHarness
{
    public function __construct(
        private readonly RabbitMQConnection $rabbitConnection
    ) {}

    public function run(
        Command $console,
        int $max,
        int $step,
        int $messagesPerLevel,
        int $rpcCount,
        int $timeoutSeconds,
        int $outboxCount,
        int $consumerWorkers = 1,
        int $outboxWorkers = 1,
        string $workload = 'light'
    ): int {
        $max = max(0, $max);
        $step = max(1, $step);
        $messagesPerLevel = max(1, $messagesPerLevel);
        $rpcCount = max(1, $rpcCount);
        $timeoutSeconds = max(5, $timeoutSeconds);
        $outboxCount = max(1, $outboxCount);
        $consumerWorkers = max(1, $consumerWorkers);
        $outboxWorkers = max(1, $outboxWorkers);
        $workload = trim($workload) !== '' ? trim($workload) : 'light';

        $checks = [];
        $ramp = [];
        $consumers = [];
        $outboxWorkerPool = [];

        try {
            $console->info('Preparing MicroRabbit demo environment...');
            $this->resetState();
            $this->runArtisan($console, 'micro:cache');

            for ($i = 0; $i < $consumerWorkers; $i++) {
                $consumers[] = $this->startProcess([PHP_BINARY, 'artisan', 'micro:consume'], base_path(), 2);
            }
            $console->line("Consumer workers started: {$consumerWorkers}");

            $baseFastTarget = ((int) Cache::get('bench:fast:processed', 0)) + 10;
            for ($i = 0; $i < 10; $i++) {
                MicroRabbit::publish('bench.fast', ['seq' => $i]);
            }
            $this->flushPublisherConfirms();
            $publishOk = $this->waitForCounter('bench:fast:processed', $baseFastTarget, $timeoutSeconds, $consumers, $console, 'publish_consume');
            $checks['publish_consume'] = $publishOk;

            $rpcSuccess = 0;
            for ($i = 0; $i < $rpcCount; $i++) {
                try {
                    $response = MicroRabbit::request('bench.rpc', ['n' => $i], 3);
                    if (($response['echo']['n'] ?? null) === $i) {
                        $rpcSuccess++;
                    }
                } catch (Throwable) {
                }
            }
            $checks['rpc'] = $rpcSuccess === $rpcCount;

            $flakyJobId = 'flaky-'.uniqid();
            $flakyTarget = ((int) Cache::get('bench:flaky:processed', 0)) + 1;
            MicroRabbit::publish('bench.flaky', ['job_id' => $flakyJobId, 'fail_until' => 2]);
            $this->flushPublisherConfirms();
            $flakyOk = $this->waitForCounter('bench:flaky:processed', $flakyTarget, $timeoutSeconds, $consumers, $console, 'retry_flow');
            $checks['retry_flow'] = $flakyOk;

            $noRetryJobId = 'noretry-'.uniqid();
            $noRetryRecoveredTarget = ((int) Cache::get('bench:no-retry:processed', 0)) + 1;
            MicroRabbit::publish('bench.no_retry', ['job_id' => $noRetryJobId]);
            $this->flushPublisherConfirms();
            usleep(800000);
            $failedBeforeRetry = $this->queueMessageCount('bench_main_failed');
            $checks['dlq_has_message'] = $failedBeforeRetry >= 1;

            $this->runArtisan($console, 'micro:retry', ['queue' => 'bench_main']);
            $noRetryRecovered = $this->waitForCounter('bench:no-retry:processed', $noRetryRecoveredTarget, $timeoutSeconds, $consumers, $console, 'retry_command_recovered');
            $checks['retry_command_recovered'] = $noRetryRecovered;

            config(['micro-rabbitmq.features.outbox.enabled' => true]);
            $outboxFastTarget = ((int) Cache::get('bench:fast:processed', 0)) + $outboxCount;
            for ($i = 0; $i < $outboxCount; $i++) {
                MicroRabbit::publish('bench.fast', ['outbox_seq' => $i]);
            }

            $outboxRows = (int) DB::table('micro_outbox')->count();
            $checks['outbox_buffered'] = $outboxRows >= $outboxCount;

            for ($i = 0; $i < $outboxWorkers; $i++) {
                $outboxWorkerPool[] = $this->startProcess([PHP_BINARY, 'artisan', 'micro:outbox:work'], base_path(), 2);
            }
            $outboxDrained = $this->waitForOutboxEmpty($timeoutSeconds, $outboxWorkerPool, $console, 'outbox_drain');
            $outboxDelivered = $this->waitForCounter('bench:fast:processed', $outboxFastTarget, $timeoutSeconds, $consumers, $console, 'outbox_deliver');
            $checks['outbox_drain'] = $outboxDrained && $outboxDelivered;

            foreach ($outboxWorkerPool as $outboxWorker) {
                $this->stopProcess($outboxWorker);
            }
            $outboxWorkerPool = [];
            config(['micro-rabbitmq.features.outbox.enabled' => false]);

            $console->info("Running pressure ramp 0..{$max} (step {$step}), workload={$workload}...");
            for ($level = 0; $level <= $max; $level += $step) {
                $events = max(1, $level * $messagesPerLevel);
                $perfCounterKey = "bench:workload:{$workload}:processed";
                $target = ((int) Cache::get($perfCounterKey, 0)) + $events;
                $startedAt = microtime(true);

                for ($i = 0; $i < $events; $i++) {
                    MicroRabbit::publish('bench.fast', [
                        'level' => $level,
                        'idx' => $i,
                        'workload' => $workload,
                    ]);
                }
                $this->flushPublisherConfirms();

                $waitBudget = $timeoutSeconds + (int) ceil($events / 50);
                $console->line("  waiting target={$target} (budget={$waitBudget}s)...");
                $done = $this->waitForCounter($perfCounterKey, $target, $waitBudget, $consumers, $console, "ramp.load.{$level}");
                $elapsed = max(0.001, microtime(true) - $startedAt);

                $throughput = (int) round($events / $elapsed);
                $ramp[] = [
                    'level' => $level,
                    'events' => $events,
                    'elapsed_sec' => round($elapsed, 3),
                    'throughput_eps' => $throughput,
                    'ok' => $done,
                ];

                $state = $done ? 'OK' : 'TIMEOUT';
                $console->line("  load={$level} | events={$events} | {$throughput} eps | {$state}");
            }

            $this->runArtisan($console, 'micro:health');

            $allChecksOk = ! in_array(false, $checks, true);
            $rampOk = ! collect($ramp)->contains(fn (array $row) => $row['ok'] === false);
            $finalOk = $allChecksOk && $rampOk;

            $console->newLine();
            $console->info('========== MicroRabbit Pressure Summary ==========');
            foreach ($checks as $name => $ok) {
                $console->line(sprintf('%-30s %s', $name, $ok ? 'PASS' : 'FAIL'));
            }
            $console->line(sprintf('%-30s %s', 'ramp_levels', count($ramp)));
            $console->line(sprintf('%-30s %s', 'ramp_status', $rampOk ? 'PASS' : 'FAIL'));
            $console->line(sprintf('%-30s %s', 'overall', $finalOk ? 'PASS' : 'FAIL'));
            $console->line('==================================================');

            return $finalOk ? Command::SUCCESS : Command::FAILURE;
        } catch (Throwable $e) {
            $console->error('Pressure harness failed: '.$e->getMessage());

            return Command::FAILURE;
        } finally {
            foreach ($outboxWorkerPool as $outboxWorker) {
                $this->stopProcess($outboxWorker);
            }
            foreach ($consumers as $consumer) {
                $this->stopProcess($consumer);
            }
            config(['micro-rabbitmq.features.outbox.enabled' => false]);
            $this->rabbitConnection->close();
        }
    }

    private function resetState(): void
    {
        Cache::flush();

        if (DB::getSchemaBuilder()->hasTable('micro_outbox')) {
            DB::table('micro_outbox')->truncate();
        }

        $this->deleteQueues([
            'bench_main',
            'bench_main_failed',
            'bench_main_delayed',
            'bench_rpc',
            'bench_rpc_failed',
            'bench_rpc_delayed',
        ]);
    }

    private function runArtisan(Command $console, string $command, array $arguments = []): void
    {
        $code = Artisan::call($command, $arguments);
        $output = trim(Artisan::output());
        if ($output !== '') {
            $console->line($output);
        }

        if ($code !== Command::SUCCESS) {
            throw new RuntimeException("Artisan command failed: {$command}");
        }
    }

    private function startProcess(array $command, string $workingDir, int $bootSeconds): Process
    {
        $process = new Process($command, $workingDir);
        $process->setTimeout(null);
        $process->start();

        usleep($bootSeconds * 1000000);

        if (! $process->isRunning()) {
            throw new RuntimeException("Process failed: ".implode(' ', $command)."\n".$process->getErrorOutput().$process->getOutput());
        }

        return $process;
    }

    private function stopProcess(Process $process): void
    {
        if (! $process->isRunning()) {
            return;
        }

        $process->signal(SIGINT);
        usleep(300000);

        if ($process->isRunning()) {
            $process->stop(2, SIGTERM);
        }
    }

    private function waitForCounter(
        string $key,
        int $target,
        int $timeoutSeconds,
        array $watchProcesses = [],
        ?Command $console = null,
        string $label = 'counter'
    ): bool
    {
        $deadline = microtime(true) + $timeoutSeconds;
        $lastProgressAt = 0.0;
        $lastHealthCheckAt = 0.0;

        while (microtime(true) < $deadline) {
            $value = (int) Cache::get($key, 0);
            if ($value >= $target) {
                return true;
            }

            $now = microtime(true);
            if ($watchProcesses !== [] && ($now - $lastHealthCheckAt) >= 2.0) {
                $lastHealthCheckAt = $now;
                $this->assertProcessesRunning($watchProcesses, $label);
            }

            if ($console !== null && ($now - $lastProgressAt) >= 5.0) {
                $lastProgressAt = $now;
                $remaining = max(0, (int) ceil($deadline - $now));
                $console->line("    progress {$label}: {$value}/{$target} (remaining ~{$remaining}s)");
            }

            usleep(100000);
        }

        return false;
    }

    private function waitForOutboxEmpty(
        int $timeoutSeconds,
        array $watchProcesses = [],
        ?Command $console = null,
        string $label = 'outbox'
    ): bool
    {
        $deadline = microtime(true) + $timeoutSeconds;
        $lastProgressAt = 0.0;
        $lastHealthCheckAt = 0.0;

        while (microtime(true) < $deadline) {
            $pending = (int) DB::table('micro_outbox')->count();
            if ($pending === 0) {
                return true;
            }

            $now = microtime(true);
            if ($watchProcesses !== [] && ($now - $lastHealthCheckAt) >= 2.0) {
                $lastHealthCheckAt = $now;
                $this->assertProcessesRunning($watchProcesses, $label);
            }

            if ($console !== null && ($now - $lastProgressAt) >= 5.0) {
                $lastProgressAt = $now;
                $remaining = max(0, (int) ceil($deadline - $now));
                $console->line("    progress {$label}: pending_outbox={$pending} (remaining ~{$remaining}s)");
            }

            usleep(100000);
        }

        return false;
    }

    private function queueMessageCount(string $queue): int
    {
        $channel = $this->rabbitConnection->connect();

        try {
            [, $messageCount] = $channel->queue_declare($queue, false, true, false, false);
        } finally {
            $this->rabbitConnection->close();
        }

        return (int) $messageCount;
    }

    private function flushPublisherConfirms(): void
    {
        $publisher = app('micro-rabbit');
        if (method_exists($publisher, 'flushPendingConfirms')) {
            $publisher->flushPendingConfirms();
        }
    }

    private function deleteQueues(array $queues): void
    {
        foreach ($queues as $queue) {
            $channel = $this->rabbitConnection->connect();
            try {
                $channel->queue_delete($queue, false, false, false);
            } catch (Throwable) {
                // Queue yo'q bo'lsa yoki channel soft-close bo'lsa keyingisiga o'tamiz.
            } finally {
                $this->rabbitConnection->close();
            }
        }
    }

    private function assertProcessesRunning(array $processes, string $label): void
    {
        foreach ($processes as $index => $process) {
            if (! ($process instanceof Process)) {
                continue;
            }

            if ($process->isRunning()) {
                continue;
            }

            $stderr = trim($process->getErrorOutput());
            $stdout = trim($process->getOutput());
            $details = trim($stderr."\n".$stdout);
            if ($details === '') {
                $details = 'No output captured.';
            }

            throw new RuntimeException("Watched process stopped ({$label}, #".($index + 1)."): {$details}");
        }
    }
}
