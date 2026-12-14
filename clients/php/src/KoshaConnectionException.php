<?php

declare(strict_types=1);

namespace Decover\Kosha;

use Throwable;

/**
 * Network-level failure: DNS resolution, connection refused, TLS handshake, or reset.
 */
class KoshaConnectionException extends KoshaException
{
    /**
     * @param bool $beforeWrite True when the failure occurred before any request bytes were sent
     *                          (DNS, connect refused, TLS handshake — safe to retry per RETRY.md rule 3).
     */
    public function __construct(
        string $message,
        public readonly bool $beforeWrite = false,
        int $attempts = 1,
        ?Throwable $previous = null,
    ) {
        parent::__construct(
            message: $message,
            status: 0,
            codeName: 'connection_error',
            retryable: false,
            attempts: $attempts,
            previous: $previous,
        );
    }

    public function kind(): string
    {
        return 'transport';
    }
}
