<?php

declare(strict_types=1);

namespace Decover\Kosha;

use Throwable;

/**
 * The per-attempt request timeout elapsed.
 */
class KoshaTimeoutException extends KoshaException
{
    public function __construct(
        string $message,
        int $attempts = 1,
        ?Throwable $previous = null,
    ) {
        parent::__construct(
            message: $message,
            status: 0,
            codeName: 'timeout',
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
