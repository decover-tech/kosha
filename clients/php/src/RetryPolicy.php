<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Normative SDK retry policy (clients/conformance/RETRY.md).
 */
final class RetryPolicy
{
    public const DEFAULT_MAX_ATTEMPTS = 3;
    public const DEFAULT_BASE_DELAY_MS = 250;
    public const DEFAULT_MAX_DELAY_MS = 8000;
    public const DEFAULT_MAX_RETRY_AFTER_MS = 30000;
    public const DEFAULT_TOTAL_BUDGET_MS = 60000;

    /**
     * POST actions under `/v1/namespaces/{ns}/` safe to replay.
     *
     * @var array<string, true>
     */
    private const IDEMPOTENT_POST_ACTIONS = [
        'search' => true,
        'exists' => true,
        'documents' => true,
        'replace' => true,
        'delete' => true,
        'flush' => true,
    ];

    private const ALLOWED_KEYS = [
        'maxAttempts' => true,
        'baseDelayMs' => true,
        'maxDelayMs' => true,
        'maxRetryAfterMs' => true,
        'totalBudgetMs' => true,
        'max_attempts' => true,
        'base_delay_ms' => true,
        'max_delay_ms' => true,
        'max_retry_after_ms' => true,
        'total_budget_ms' => true,
    ];

    public function __construct(
        public readonly int $maxAttempts = self::DEFAULT_MAX_ATTEMPTS,
        public readonly int $baseDelayMs = self::DEFAULT_BASE_DELAY_MS,
        public readonly int $maxDelayMs = self::DEFAULT_MAX_DELAY_MS,
        public readonly int $maxRetryAfterMs = self::DEFAULT_MAX_RETRY_AFTER_MS,
        public readonly int $totalBudgetMs = self::DEFAULT_TOTAL_BUDGET_MS,
    ) {
        if ($this->maxAttempts < 1) {
            throw new KoshaConfigException("retry.maxAttempts must be an integer >= 1, got {$this->maxAttempts}");
        }
        if ($this->baseDelayMs < 1) {
            throw new KoshaConfigException("retry.baseDelayMs must be a positive integer, got {$this->baseDelayMs}");
        }
        if ($this->maxDelayMs < 1) {
            throw new KoshaConfigException("retry.maxDelayMs must be a positive integer, got {$this->maxDelayMs}");
        }
        if ($this->maxRetryAfterMs < 1) {
            throw new KoshaConfigException("retry.maxRetryAfterMs must be a positive integer, got {$this->maxRetryAfterMs}");
        }
        if ($this->totalBudgetMs < 1) {
            throw new KoshaConfigException("retry.totalBudgetMs must be a positive integer, got {$this->totalBudgetMs}");
        }
    }

    /**
     * @param array<string, mixed> $options
     */
    public static function fromArray(array $options): self
    {
        $unknown = [];
        foreach (array_keys($options) as $k) {
            if (!isset(self::ALLOWED_KEYS[(string) $k])) {
                $unknown[] = (string) $k;
            }
        }
        if ($unknown !== []) {
            throw new KoshaConfigException('retry: unknown option(s) ' . implode(', ', $unknown));
        }

        $intOpt = static function (string $camel, string $snake, int $default) use ($options): int {
            $hasCamel = array_key_exists($camel, $options);
            $hasSnake = array_key_exists($snake, $options);
            if ($hasCamel && $hasSnake) {
                throw new KoshaConfigException("retry: specify only one of {$camel} or {$snake}");
            }
            if (!$hasCamel && !$hasSnake) {
                return $default;
            }
            $val = $hasCamel ? $options[$camel] : $options[$snake];
            if (!is_int($val) || $val < 1) {
                throw new KoshaConfigException("retry.{$camel} must be a positive integer");
            }
            return $val;
        };

        return new self(
            maxAttempts: $intOpt('maxAttempts', 'max_attempts', self::DEFAULT_MAX_ATTEMPTS),
            baseDelayMs: $intOpt('baseDelayMs', 'base_delay_ms', self::DEFAULT_BASE_DELAY_MS),
            maxDelayMs: $intOpt('maxDelayMs', 'max_delay_ms', self::DEFAULT_MAX_DELAY_MS),
            maxRetryAfterMs: $intOpt('maxRetryAfterMs', 'max_retry_after_ms', self::DEFAULT_MAX_RETRY_AFTER_MS),
            totalBudgetMs: $intOpt('totalBudgetMs', 'total_budget_ms', self::DEFAULT_TOTAL_BUDGET_MS),
        );
    }

    /**
     * Reports whether replaying `method path` cannot change the outcome (RETRY.md).
     */
    public static function isIdempotent(string $method, string $path): bool
    {
        $m = strtoupper($method);
        if ($m === 'GET' || $m === 'HEAD') {
            return true;
        }

        $clean = explode('?', $path, 2)[0];
        $parts = array_values(array_filter(explode('/', $clean), static fn (string $s): bool => $s !== ''));
        if (count($parts) < 2 || $parts[0] !== 'v1' || $parts[1] !== 'namespaces') {
            return false;
        }
        if ($m === 'DELETE') {
            return count($parts) === 3;
        }
        if ($m === 'POST' && count($parts) === 4) {
            return isset(self::IDEMPOTENT_POST_ACTIONS[$parts[3]]);
        }
        return false;
    }

    /**
     * Applies RETRY.md rules 1 and 2 to an HTTP error response.
     *
     * `$replaySafe` is `$idempotent || $retryNonIdempotent`.
     */
    public static function isRetryableStatus(
        int $status,
        mixed $body,
        bool $idempotent,
        ?bool $replaySafe = null,
    ): bool {
        $safe = $replaySafe ?? $idempotent;

        if (is_array($body)) {
            if (is_array($body['details'] ?? null) && ($body['details']['outcome'] ?? null) === 'unknown') {
                return $safe;
            }
            if (is_bool($body['retryable'] ?? null)) {
                return $body['retryable'];
            }
        }

        if ($status === 429 || $status === 503) {
            return true;
        }
        if ($status === 502 || $status === 504) {
            return $idempotent;
        }
        return false;
    }

    /**
     * Extracts the server-requested delay in ms: JSON `retry_after_ms` first,
     * else the `Retry-After` header (delta-seconds or HTTP-date).
     *
     * @param array<string, string> $headers
     */
    public static function serverDelayMs(mixed $body, array $headers, ?int $nowMs = null): ?int
    {
        if (is_array($body) && isset($body['retry_after_ms'])) {
            $raw = $body['retry_after_ms'];
            if ((is_int($raw) || (is_float($raw) && is_finite($raw))) && $raw >= 0) {
                return (int) round((float) $raw);
            }
        }

        $headerVal = null;
        foreach ($headers as $k => $v) {
            if (strtolower($k) === 'retry-after') {
                $headerVal = $v;
                break;
            }
        }

        return self::parseRetryAfter($headerVal, $nowMs);
    }

    /**
     * Parses a `Retry-After` header value (delta-seconds or HTTP-date) to milliseconds.
     */
    public static function parseRetryAfter(?string $value, ?int $nowMs = null): ?int
    {
        if ($value === null) {
            return null;
        }
        $v = trim($value);
        if ($v === '') {
            return null;
        }
        if (preg_match('/^\d+$/', $v) === 1) {
            return ((int) $v) * 1000;
        }
        // Require at least one ASCII letter so bare decimals like "1.5" are not parsed as dates.
        if (preg_match('/[A-Za-z]/', $v) !== 1) {
            return null;
        }
        $ts = strtotime($v);
        if ($ts === false) {
            return null;
        }
        $now = $nowMs ?? (int) round(microtime(true) * 1000.0);
        return max(0, ($ts * 1000) - $now);
    }

    /**
     * Full jitter: `rand(0, min(maxDelayMs, baseDelayMs * 2^retry))`, `retry` starting from 0.
     *
     * @param (callable(): float)|null $randomFloat Optional RNG in [0, 1) for deterministic tests
     */
    public function backoffMs(int $retry, ?callable $randomFloat = null): int
    {
        $shift = max(0, min($retry, 30));
        $scaled = $this->baseDelayMs * (1 << $shift);
        $cap = min($this->maxDelayMs, $scaled);
        if ($cap <= 0) {
            return 0;
        }
        if ($randomFloat !== null) {
            $r = max(0.0, min(0.9999999999, (float) $randomFloat()));
            return (int) floor($r * $cap);
        }
        return random_int(0, $cap - 1);
    }
}
