<?php

namespace App\Jobs;

use App\Models\Application;
use App\Models\GithubApp;
use Illuminate\Bus\Queueable;
use Illuminate\Contracts\Queue\ShouldQueue;
use Illuminate\Foundation\Bus\Dispatchable;
use Illuminate\Queue\InteractsWithQueue;
use Illuminate\Queue\Middleware\WithoutOverlapping;
use Illuminate\Queue\SerializesModels;
use Illuminate\Support\Carbon;
use Illuminate\Support\Facades\Log;
use Visus\Cuid2\Cuid2;

class GitRepositoryPollingJob implements ShouldQueue
{
    use Dispatchable, InteractsWithQueue, Queueable, SerializesModels;

    public function __construct()
    {
        $this->onQueue($this->determineQueue());
    }

    private function determineQueue(): string
    {
        $preferredQueue = 'crons';
        $fallbackQueue = 'high';

        $configuredQueues = explode(',', env('HORIZON_QUEUES', 'high,default'));

        return in_array($preferredQueue, $configuredQueues) ? $preferredQueue : $fallbackQueue;
    }

    public function middleware(): array
    {
        return [
            (new WithoutOverlapping('git-repository-polling'))
                ->expireAfter(120)
                ->dontRelease(),
        ];
    }

    public function handle(): void
    {
        $now = Carbon::now();

        $applications = Application::query()
            ->where('git_polling_enabled', true)
            ->whereNotNull('source_id')
            ->whereNotNull('git_repository')
            ->whereNotNull('git_branch')
            ->get();

        foreach ($applications as $application) {
            if (! $this->isDue($application, $now)) {
                continue;
            }

            try {
                $this->pollApplication($application);
            } catch (\Throwable $e) {
                Log::warning('GitRepositoryPollingJob: polling failed for application', [
                    'application_uuid' => $application->uuid,
                    'error' => $e->getMessage(),
                ]);
            } finally {
                $application->forceFill(['last_polled_at' => Carbon::now()])->save();
            }
        }
    }

    private function isDue(Application $application, Carbon $now): bool
    {
        $interval = max(1, (int) $application->git_polling_interval);

        if ($application->last_polled_at === null) {
            return true;
        }

        return $application->last_polled_at->copy()->addMinutes($interval)->lte($now);
    }

    private function pollApplication(Application $application): void
    {
        $source = $application->source;
        if (! $source || $source->getMorphClass() !== GithubApp::class) {
            return;
        }

        if (! $application->isDeployable()) {
            return;
        }

        [$owner, $repo] = $this->parseRepository($application->git_repository);
        if ($owner === null || $repo === null) {
            return;
        }

        $branch = $application->git_branch;
        $endpoint = "/repos/{$owner}/{$repo}/branches/".rawurlencode($branch);
        $response = githubApi($source, $endpoint, throwError: false);
        $latestSha = data_get($response, 'data.commit.sha');

        if (! is_string($latestSha) || $latestSha === '') {
            return;
        }

        $previousSha = $application->last_polled_commit;

        if ($previousSha === $latestSha) {
            return;
        }

        $shouldDeploy = true;

        if ($previousSha !== null && filled($application->watch_paths)) {
            $shouldDeploy = $this->isWatchPathMatch($source, $owner, $repo, $previousSha, $latestSha, $application);
        }

        if ($shouldDeploy) {
            $this->queueDeployment($application, $latestSha);
        }

        $application->forceFill(['last_polled_commit' => $latestSha])->save();
    }

    private function parseRepository(string $repository): array
    {
        $path = parse_url($repository, PHP_URL_PATH) ?? $repository;
        $path = ltrim($path, '/');
        $path = preg_replace('/\.git$/', '', $path);
        $parts = explode('/', $path);

        if (count($parts) < 2) {
            return [null, null];
        }

        return [$parts[0], $parts[1]];
    }

    private function isWatchPathMatch(GithubApp $source, string $owner, string $repo, string $base, string $head, Application $application): bool
    {
        try {
            $compareEndpoint = "/repos/{$owner}/{$repo}/compare/{$base}...{$head}";
            $response = githubApi($source, $compareEndpoint, throwError: false);
            $files = data_get($response, 'data.files');

            if (! is_iterable($files)) {
                return true; // Fail open — better to over-deploy than miss changes
            }

            $changedFiles = collect($files)->pluck('filename')->filter()->values();

            return $application->isWatchPathsTriggered($changedFiles);
        } catch (\Throwable $e) {
            Log::warning('GitRepositoryPollingJob: compare API failed, deploying anyway', [
                'application_uuid' => $application->uuid,
                'error' => $e->getMessage(),
            ]);

            return true;
        }
    }

    private function queueDeployment(Application $application, string $sha): void
    {
        $deploymentUuid = new Cuid2;

        $result = queue_application_deployment(
            application: $application,
            deployment_uuid: $deploymentUuid,
            force_rebuild: false,
            commit: $sha,
            is_webhook: false,
        );

        Log::info('GitRepositoryPollingJob: deployment triggered', [
            'application_uuid' => $application->uuid,
            'commit' => $sha,
            'status' => data_get($result, 'status'),
        ]);
    }
}
