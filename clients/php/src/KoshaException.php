<?php

declare(strict_types=1);

namespace Decover\Kosha;

use Throwable;

/**
 * Base exception for all Kosha SDK failures.
 *
 * Branch on `$status` or `$codeName`, never on `$message`.
 */
class KoshaException extends \RuntimeException
{
    /**
     * @param array<string, mixed>|null $details
     */
    public function __construct(
        string $message,
        public readonly int $status = 0,
        public readonly string $codeName = 'unknown',
        public readonly bool $retryable = false,
        public readonly ?int $retryAfterMs = null,
        public readonly ?string $requestId = null,
        public readonly ?array $details = null,
        public int $attempts = 1,
        public readonly mixed $rawBody = null,
        ?Throwable $previous = null,
    ) {
        parent::__construct($message, $status, $previous);
    }

    /**
     * Builds an exception from a non-2xx HTTP response.
     *
     * @param array<string, string> $headers Lowercase-keyed response headers
     */
    public static function fromResponse(
        int $status,
        mixed $body,
        array $headers,
        ?int $retryAfterMs = null,
        int $attempts = 1,
    ): self {
        $obj = is_array($body) ? $body : null;
        $str = static fn (mixed $v): ?string => is_string($v) && $v !== '' ? $v : null;

        $codeName = $str($obj['code'] ?? null)
            ?? $str($obj['reason'] ?? null)
            ?? 'unknown';

        $message = $str($obj['error'] ?? null) ?? "HTTP {$status}";

        $requestId = $str($obj['request_id'] ?? null);
        if ($requestId === null) {
            foreach ($headers as $k => $v) {
                if (strtolower($k) === 'x-request-id' && $v !== '') {
                    $requestId = $v;
                    break;
                }
            }
        }

        $details = isset($obj['details']) && is_array($obj['details']) ? $obj['details'] : null;

        return new self(
            message: $message,
            status: $status,
            codeName: $codeName,
            retryable: ($obj['retryable'] ?? null) === true,
            retryAfterMs: $retryAfterMs,
            requestId: $requestId,
            details: $details,
            attempts: $attempts,
            rawBody: $body,
        );
    }

    /**
     * Conformance error classification: "http", "transport", or "config".
     */
    public function kind(): string
    {
        return $this->status > 0 ? 'http' : 'transport';
    }
}
