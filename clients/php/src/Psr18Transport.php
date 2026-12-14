<?php

declare(strict_types=1);

namespace Decover\Kosha;

use Psr\Http\Client\ClientExceptionInterface;
use Psr\Http\Client\ClientInterface;
use Psr\Http\Client\NetworkExceptionInterface;
use Psr\Http\Message\RequestFactoryInterface;
use Psr\Http\Message\StreamFactoryInterface;

/**
 * PSR-18 / PSR-17 HTTP transport adapter (e.g. Guzzle, Symfony HttpClient, HTTPlug).
 */
final class Psr18Transport implements HttpTransportInterface
{
    public function __construct(
        private readonly ClientInterface $client,
        private readonly RequestFactoryInterface $requestFactory,
        private readonly StreamFactoryInterface $streamFactory,
    ) {
    }

    public function send(
        string $method,
        string $url,
        array $headers,
        ?string $body,
        float $timeoutSeconds,
    ): HttpResponse {
        $request = $this->requestFactory->createRequest(strtoupper($method), $url);
        foreach ($headers as $name => $value) {
            $request = $request->withHeader($name, $value);
        }
        if ($body !== null) {
            $request = $request->withBody($this->streamFactory->createStream($body));
        }

        try {
            $response = $this->client->sendRequest($request);
        } catch (NetworkExceptionInterface $e) {
            throw $this->classifyException($e, $method, $url, $timeoutSeconds);
        } catch (ClientExceptionInterface $e) {
            throw $this->classifyException($e, $method, $url, $timeoutSeconds);
        }

        $respHeaders = [];
        foreach ($response->getHeaders() as $name => $values) {
            $respHeaders[strtolower((string) $name)] = implode(', ', $values);
        }

        return new HttpResponse(
            status: $response->getStatusCode(),
            headers: $respHeaders,
            body: (string) $response->getBody(),
        );
    }

    private function classifyException(
        ClientExceptionInterface $e,
        string $method,
        string $url,
        float $timeoutSeconds,
    ): KoshaException {
        $msg = $e->getMessage();
        $lower = strtolower($msg);

        if (
            str_contains($lower, 'timed out')
            || str_contains($lower, 'timeout')
            || str_contains($lower, 'curl error 28')
        ) {
            $timeoutMs = (int) round($timeoutSeconds * 1000.0);
            return new KoshaTimeoutException(
                "{$method} {$url} timed out after {$timeoutMs} ms: {$msg}",
                previous: $e,
            );
        }

        $beforeWrite = str_contains($lower, 'connection refused')
            || str_contains($lower, 'could not resolve host')
            || str_contains($lower, 'could not connect')
            || str_contains($lower, 'name or service not known')
            || str_contains($lower, 'nodename nor servname')
            || str_contains($lower, 'ssl connect')
            || str_contains($lower, 'tls handshake')
            || str_contains($lower, 'curl error 6')
            || str_contains($lower, 'curl error 7')
            || str_contains($lower, 'curl error 35');

        return new KoshaConnectionException(
            "{$method} {$url} failed: {$msg}",
            beforeWrite: $beforeWrite,
            previous: $e,
        );
    }
}
