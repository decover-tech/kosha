<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Pluggable low-level HTTP transport contract used by Kosha's retry Transport.
 */
interface HttpTransportInterface
{
    /**
     * Executes a single HTTP attempt.
     *
     * @param array<string, string> $headers
     *
     * @throws KoshaConnectionException
     * @throws KoshaTimeoutException
     */
    public function send(
        string $method,
        string $url,
        array $headers,
        ?string $body,
        float $timeoutSeconds,
    ): HttpResponse;
}
