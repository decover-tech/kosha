<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Single HTTP execution path shared by all SDK operations:
 * auth headers, JSON serialization, normative retries (RETRY.md),
 * per-attempt timeouts, total retry budget, and bounded concurrency.
 */
final class Transport
{
    private const CALL_OPT_KEYS = [
        'timeoutMs' => true,
        'maxAttempts' => true,
        'retryNonIdempotent' => true,
        'headers' => true,
        'timeout_ms' => true,
        'max_attempts' => true,
        'retry_non_idempotent' => true,
    ];

    public readonly string $baseUrl;
    private readonly string $userAgent;
    /** @var callable(int): void */
    private $sleeper;
    /** @var callable(): int */
    private $clockNs;

    /**
     * @param array<string, string> $headers
     * @param (callable(int): void)|null $sleeper Optional sleep hook (milliseconds) for tests
     * @param (callable(): int)|null $clockNs Optional monotonic clock hook (nanoseconds) for tests
     */
    public function __construct(
        string $baseUrl,
        private readonly string $apiKey,
        public readonly RetryPolicy $retry = new RetryPolicy(),
        private readonly float $timeoutMs = 30000.0,
        private readonly array $headers = [],
        private readonly HttpTransportInterface $http = new CurlTransport(),
        ?callable $sleeper = null,
        ?callable $clockNs = null,
    ) {
        $this->baseUrl = rtrim($baseUrl, '/');
        $this->userAgent = sprintf(
            'kosha-php/%s (php/%s; %s/%s)',
            Kosha::VERSION,
            PHP_VERSION,
            strtolower(PHP_OS_FAMILY),
            php_uname('m'),
        );
        $this->sleeper = $sleeper ?? static function (int $ms): void {
            if ($ms > 0) {
                usleep($ms * 1000);
            }
        };
        $this->clockNs = $clockNs ?? static fn (): int => hrtime(true);
    }

    /**
     * Executes an HTTP request with full RETRY.md compliance.
     *
     * @param array<string, mixed> $callOpts
     *
     * @throws KoshaException
     */
    public function request(string $method, string $path, mixed $body = null, array $callOpts = []): mixed
    {
        $prepared = $this->prepareCall($method, $path, $body, $callOpts);
        $startedNs = ($this->clockNs)();

        for ($attempt = 1; ; $attempt++) {
            $serverDelay = null;
            $retry = false;
            $error = null;

            try {
                $resp = $this->http->send(
                    $prepared['method'],
                    $prepared['url'],
                    $prepared['headers'],
                    $prepared['payload'],
                    $prepared['timeoutSeconds'],
                );

                $evaluated = $this->evaluateResponse($resp, $attempt, $prepared['idempotent'], $prepared['replaySafe']);
                if ($evaluated['ok']) {
                    return $evaluated['data'];
                }
                $error = $evaluated['error'];
                $retry = $evaluated['retry'];
                $serverDelay = $evaluated['serverDelay'];
            } catch (KoshaTimeoutException $e) {
                $e->attempts = $attempt;
                $error = $e;
                $retry = $prepared['replaySafe'];
            } catch (KoshaConnectionException $e) {
                $e->attempts = $attempt;
                $error = $e;
                $retry = $e->beforeWrite || $prepared['replaySafe'];
            }

            if (!$retry || $attempt >= $prepared['maxAttempts']) {
                throw $error;
            }

            $delayMs = $this->computeRetryDelay($attempt, $serverDelay, $startedNs, $error);
            if ($delayMs === null) {
                throw $error;
            }

            ($this->sleeper)($delayMs);
        }
    }

    /**
     * Executes multiple independent requests with bounded concurrency.
     *
     * Uses `CurlTransport::sendMulti()` when available and concurrency > 1,
     * applying the exact same RETRY.md policy per request. Falls back to
     * sequential execution for non-concurrent transports (e.g. PSR-18).
     *
     * @param array<int|string, array{method: string, path: string, body?: mixed, callOpts?: array<string, mixed>}> $requests
     *
     * @return array<int|string, array{ok: true, data: mixed}|array{ok: false, error: KoshaException}>
     */
    public function requestMany(array $requests, int $concurrency = 4): array
    {
        if ($requests === []) {
            return [];
        }

        // Prepare and validate all requests eagerly before sending anything.
        $preparedList = [];
        foreach ($requests as $key => $spec) {
            $preparedList[$key] = $this->prepareCall(
                $spec['method'],
                $spec['path'],
                $spec['body'] ?? null,
                $spec['callOpts'] ?? [],
            );
        }

        if (!$this->http instanceof CurlTransport || count($preparedList) <= 1 || $concurrency <= 1) {
            $outcomes = [];
            foreach ($requests as $key => $spec) {
                try {
                    $data = $this->request(
                        $spec['method'],
                        $spec['path'],
                        $spec['body'] ?? null,
                        $spec['callOpts'] ?? [],
                    );
                    $outcomes[$key] = ['ok' => true, 'data' => $data];
                } catch (KoshaException $e) {
                    $outcomes[$key] = ['ok' => false, 'error' => $e];
                }
            }
            return $outcomes;
        }

        $nowNs = ($this->clockNs)();
        $pending = [];
        foreach ($preparedList as $key => $prepared) {
            $pending[$key] = [
                'prepared' => $prepared,
                'attempt' => 0,
                'startedNs' => $nowNs,
                'nextReadyNs' => $nowNs,
            ];
        }

        $outcomes = [];

        while ($pending !== []) {
            $nowNs = ($this->clockNs)();
            $batch = [];
            $earliestReadyNs = null;

            foreach ($pending as $key => $state) {
                if ($state['nextReadyNs'] <= $nowNs) {
                    $p = $state['prepared'];
                    $batch[$key] = [
                        'method' => $p['method'],
                        'url' => $p['url'],
                        'headers' => $p['headers'],
                        'body' => $p['payload'],
                        'timeoutSeconds' => $p['timeoutSeconds'],
                    ];
                } else {
                    if ($earliestReadyNs === null || $state['nextReadyNs'] < $earliestReadyNs) {
                        $earliestReadyNs = $state['nextReadyNs'];
                    }
                }
            }

            if ($batch === []) {
                $waitMs = max(1, (int) ceil(($earliestReadyNs - $nowNs) / 1_000_000.0));
                ($this->sleeper)($waitMs);
                continue;
            }

            $responses = $this->http->sendMulti($batch, $concurrency);

            foreach ($responses as $key => $res) {
                $state = $pending[$key];
                $attempt = $state['attempt'] + 1;
                $pending[$key]['attempt'] = $attempt;
                $p = $state['prepared'];

                $serverDelay = null;
                $retry = false;
                $error = null;

                if ($res instanceof HttpResponse) {
                    $evaluated = $this->evaluateResponse($res, $attempt, $p['idempotent'], $p['replaySafe']);
                    if ($evaluated['ok']) {
                        $outcomes[$key] = ['ok' => true, 'data' => $evaluated['data']];
                        unset($pending[$key]);
                        continue;
                    }
                    $error = $evaluated['error'];
                    $retry = $evaluated['retry'];
                    $serverDelay = $evaluated['serverDelay'];
                } elseif ($res instanceof KoshaTimeoutException) {
                    $res->attempts = $attempt;
                    $error = $res;
                    $retry = $p['replaySafe'];
                } elseif ($res instanceof KoshaConnectionException) {
                    $res->attempts = $attempt;
                    $error = $res;
                    $retry = $res->beforeWrite || $p['replaySafe'];
                } else {
                    $res->attempts = $attempt;
                    $error = $res;
                    $retry = false;
                }

                if (!$retry || $attempt >= $p['maxAttempts']) {
                    $outcomes[$key] = ['ok' => false, 'error' => $error];
                    unset($pending[$key]);
                    continue;
                }

                $delayMs = $this->computeRetryDelay($attempt, $serverDelay, $state['startedNs'], $error);
                if ($delayMs === null) {
                    $outcomes[$key] = ['ok' => false, 'error' => $error];
                    unset($pending[$key]);
                    continue;
                }

                $pending[$key]['nextReadyNs'] = ($this->clockNs)() + ($delayMs * 1_000_000);
            }
        }

        $ordered = [];
        foreach (array_keys($requests) as $key) {
            $ordered[$key] = $outcomes[$key];
        }
        return $ordered;
    }

    /**
     * @param array<string, mixed> $callOpts
     *
     * @return array{
     *   method: string,
     *   url: string,
     *   headers: array<string, string>,
     *   payload: ?string,
     *   timeoutSeconds: float,
     *   maxAttempts: int,
     *   idempotent: bool,
     *   replaySafe: bool
     * }
     */
    private function prepareCall(string $method, string $path, mixed $body, array $callOpts): array
    {
        self::validateCallOpts($callOpts);

        $upperMethod = strtoupper(trim($method));
        if ($upperMethod === '') {
            throw new KoshaConfigException('HTTP method must be a non-empty string');
        }

        $normalizedPath = str_starts_with($path, '/') ? $path : '/' . $path;
        $url = $this->baseUrl . $normalizedPath;
        $idempotent = RetryPolicy::isIdempotent($upperMethod, $normalizedPath);

        $retryNonIdem = $callOpts['retryNonIdempotent'] ?? $callOpts['retry_non_idempotent'] ?? false;
        if (!is_bool($retryNonIdem)) {
            throw new KoshaConfigException('retryNonIdempotent must be a boolean');
        }
        $replaySafe = $idempotent || $retryNonIdem;

        $timeoutMs = $callOpts['timeoutMs'] ?? $callOpts['timeout_ms'] ?? $this->timeoutMs;
        if ((!is_int($timeoutMs) && !is_float($timeoutMs)) || !is_finite((float) $timeoutMs) || $timeoutMs <= 0) {
            throw new KoshaConfigException('timeoutMs must be a positive number');
        }

        $maxAttempts = $callOpts['maxAttempts'] ?? $callOpts['max_attempts'] ?? $this->retry->maxAttempts;
        if (!is_int($maxAttempts) || $maxAttempts < 1) {
            throw new KoshaConfigException('maxAttempts must be an integer >= 1');
        }

        // Serialize once so every retry attempt replays the exact same bytes.
        $payload = null;
        if ($body !== null) {
            try {
                $payload = json_encode(
                    $body,
                    JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR,
                );
            } catch (\JsonException $e) {
                throw new KoshaConfigException("failed to encode request body as JSON: {$e->getMessage()}");
            }
        }

        $extraHeaders = $callOpts['headers'] ?? [];
        if (!is_array($extraHeaders)) {
            throw new KoshaConfigException('headers must be an associative array of string => string');
        }

        $headers = [];
        foreach ($this->headers as $k => $v) {
            $headers[$k] = $v;
        }
        foreach ($extraHeaders as $k => $v) {
            if (!is_string($k) || !is_string($v)) {
                throw new KoshaConfigException('headers must map string keys to string values');
            }
            $headers[$k] = $v;
        }
        $headers['Authorization'] = "Bearer {$this->apiKey}";
        $headers['Accept'] = 'application/json';
        $headers['User-Agent'] = $this->userAgent;
        if ($payload !== null) {
            $headers['Content-Type'] = 'application/json';
        }

        return [
            'method' => $upperMethod,
            'url' => $url,
            'headers' => $headers,
            'payload' => $payload,
            'timeoutSeconds' => ((float) $timeoutMs) / 1000.0,
            'maxAttempts' => $maxAttempts,
            'idempotent' => $idempotent,
            'replaySafe' => $replaySafe,
        ];
    }

    /**
     * @return array{ok: true, data: mixed}|array{ok: false, error: KoshaException, retry: bool, serverDelay: ?int}
     */
    private function evaluateResponse(
        HttpResponse $resp,
        int $attempt,
        bool $idempotent,
        bool $replaySafe,
    ): array {
        if ($resp->status >= 200 && $resp->status < 300) {
            if (trim($resp->body) === '') {
                return ['ok' => true, 'data' => []];
            }
            try {
                $decoded = json_decode($resp->body, true, 512, JSON_THROW_ON_ERROR);
                return ['ok' => true, 'data' => $decoded];
            } catch (\JsonException $e) {
                return [
                    'ok' => false,
                    'error' => new KoshaException(
                        message: "invalid JSON in response: {$e->getMessage()}",
                        status: $resp->status,
                        codeName: 'invalid_json',
                        attempts: $attempt,
                        rawBody: $resp->body,
                        previous: $e,
                    ),
                    'retry' => false,
                    'serverDelay' => null,
                ];
            }
        }

        $parsed = $resp->body;
        if (trim($resp->body) !== '') {
            try {
                $parsed = json_decode($resp->body, true, 512, JSON_THROW_ON_ERROR);
            } catch (\JsonException) {
                // Keep raw response string.
            }
        }

        $serverDelay = RetryPolicy::serverDelayMs($parsed, $resp->headers);
        $error = KoshaException::fromResponse($resp->status, $parsed, $resp->headers, $serverDelay, $attempt);
        $retry = RetryPolicy::isRetryableStatus($resp->status, $parsed, $idempotent, $replaySafe);

        return [
            'ok' => false,
            'error' => $error,
            'retry' => $retry,
            'serverDelay' => $serverDelay,
        ];
    }

    /**
     * Computes delay before next attempt, or null if giving up immediately per RETRY.md.
     */
    private function computeRetryDelay(int $attempt, ?int $serverDelay, int $startedNs, KoshaException $error): ?int
    {
        if ($serverDelay !== null) {
            if ($serverDelay > $this->retry->maxRetryAfterMs) {
                return null;
            }
            $delayMs = $serverDelay + random_int(0, 99);
        } else {
            $delayMs = $this->retry->backoffMs($attempt - 1);
        }

        $elapsedMs = (($this->clockNs)() - $startedNs) / 1_000_000.0;
        if ($elapsedMs + $delayMs > $this->retry->totalBudgetMs) {
            return null;
        }

        return $delayMs;
    }

    /**
     * @param array<string, mixed> $callOpts
     */
    public static function validateCallOpts(array $callOpts): void
    {
        $unknown = [];
        foreach (array_keys($callOpts) as $k) {
            if (!isset(self::CALL_OPT_KEYS[(string) $k])) {
                $unknown[] = (string) $k;
            }
        }
        if ($unknown !== []) {
            throw new KoshaConfigException('call options: unsupported option(s) ' . implode(', ', $unknown));
        }
    }
}
