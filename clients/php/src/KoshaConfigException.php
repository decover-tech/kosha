<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Invalid SDK configuration or arguments; raised before any HTTP request is sent.
 */
class KoshaConfigException extends KoshaException
{
    public function __construct(string $message)
    {
        parent::__construct(
            message: $message,
            status: 0,
            codeName: 'config',
            retryable: false,
            attempts: 0,
        );
    }

    public function kind(): string
    {
        return 'config';
    }
}
