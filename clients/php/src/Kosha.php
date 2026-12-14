<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Official Kosha PHP 8.1+ SDK client for the `/v1` API (clients/SDK.md).
 *
 * ```php
 * $kosha = Kosha::fromEnv();
 * $docs = $kosha->namespace('docs', types: ['status' => 'keyword']);
 * $docs->upsert([['id' => '1', 'title' => 'Hello world', 'status' => 'open']]);
 * $res = $docs->search('hello', ['filter' => F::eq('status', 'open'), 'limit' => 10]);
 * ```
 */
final class Kosha
{
    public const VERSION = '0.1.0';

    /**
     * Natural-language namespace schema preset: standard tokenizing, English stopwords
     * and stemming on every Text field, and match-any (`or`) default query operator.
     */
    public const NATURAL_LANGUAGE_SCHEMA = [
        'default_analyzer' => ['standard', 'stop', 'stem'],
        'default_operator' => 'or',
    ];

    private readonly Transport $transport;

    /**
     * @param string|null $baseUrl Server URL (`http://` or `https://`); defaults to `KOSHA_HOST`
     * @param string|null $apiKey Tenant API key; defaults to `KOSHA_API_KEY`
     * @param int|float $timeoutMs Per-attempt timeout in milliseconds (default 30000)
     * @param RetryPolicy|array<string, mixed>|null $retry Retry policy (clients/conformance/RETRY.md)
     * @param array<string, string> $headers Extra headers sent on every request
     * @param HttpTransportInterface|null $transport Custom HTTP transport (default CurlTransport; or Psr18Transport)
     * @param (callable(int): void)|null $sleeper Optional sleep hook (ms) for deterministic unit tests
     * @param (callable(): int)|null $clockNs Optional monotonic clock hook (ns) for deterministic unit tests
     */
    public function __construct(
        ?string $baseUrl = null,
        ?string $apiKey = null,
        int|float $timeoutMs = 30000,
        RetryPolicy|array|null $retry = null,
        array $headers = [],
        ?HttpTransportInterface $transport = null,
        ?callable $sleeper = null,
        ?callable $clockNs = null,
    ) {
        $resolvedUrl = $baseUrl ?? self::env('KOSHA_HOST');
        $resolvedKey = $apiKey ?? self::env('KOSHA_API_KEY');

        if ($resolvedKey === null || $resolvedKey === '') {
            throw new KoshaConfigException('no API key: pass apiKey or set KOSHA_API_KEY');
        }
        if ($resolvedUrl === null || $resolvedUrl === '') {
            throw new KoshaConfigException('no server URL: pass baseUrl or set KOSHA_HOST');
        }
        if (preg_match('#^https?://#i', $resolvedUrl) !== 1) {
            throw new KoshaConfigException("server URL must start with http:// or https://, got {$resolvedUrl}");
        }
        if (!is_finite((float) $timeoutMs) || $timeoutMs <= 0) {
            $label = is_nan((float) $timeoutMs) ? 'NAN' : (string) $timeoutMs;
            throw new KoshaConfigException("timeoutMs must be a positive number, got {$label}");
        }

        foreach ($headers as $k => $v) {
            if (!is_string($k) || !is_string($v)) {
                throw new KoshaConfigException('headers must map string keys to string values');
            }
        }

        $policy = match (true) {
            $retry === null => new RetryPolicy(),
            $retry instanceof RetryPolicy => $retry,
            default => RetryPolicy::fromArray($retry),
        };

        $this->transport = new Transport(
            baseUrl: $resolvedUrl,
            apiKey: $resolvedKey,
            retry: $policy,
            timeoutMs: (float) $timeoutMs,
            headers: $headers,
            http: $transport ?? new CurlTransport(),
            sleeper: $sleeper,
            clockNs: $clockNs,
        );
    }

    /**
     * Creates a client reading `KOSHA_HOST` and `KOSHA_API_KEY` from the environment.
     *
     * @param RetryPolicy|array<string, mixed>|null $retry
     * @param array<string, string> $headers
     */
    public static function fromEnv(
        int|float $timeoutMs = 30000,
        RetryPolicy|array|null $retry = null,
        array $headers = [],
        ?HttpTransportInterface $transport = null,
    ): self {
        return new self(
            baseUrl: null,
            apiKey: null,
            timeoutMs: $timeoutMs,
            retry: $retry,
            headers: $headers,
            transport: $transport,
        );
    }

    /**
     * Returns an immutable ordinary-document handle for one namespace. Sends nothing.
     *
     * @param array<string, string> $types
     */
    public function namespace(string $name, array $types = [], ?string $consistency = null): KoshaNamespace
    {
        return new KoshaNamespace($this->transport, $this->nativeNamespace($name), $types, $consistency);
    }

    /**
     * Returns a wire-level handle for one namespace (field arrays and raw `/v1` bodies).
     */
    public function nativeNamespace(string $name): NativeNamespace
    {
        return new NativeNamespace($this->transport, $name);
    }

    /**
     * Returns the tenant, masked API key, scopes, plan, and account state (`GET /v1/whoami`).
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function whoami(array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('GET', '/v1/whoami', null, $callOpts);
    }

    /**
     * Lists namespaces with document/segment/manifest counts (`GET /v1/namespaces`).
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function listNamespaces(array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('GET', '/v1/namespaces', null, $callOpts);
    }

    /**
     * Lists embedding models configured on this deployment (`GET /v1/embedding-models`).
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function listEmbeddingModels(array $callOpts = []): array
    {
        /** @var array<string, mixed> */
        return $this->transport->request('GET', '/v1/embedding-models', null, $callOpts);
    }

    /**
     * Creates a namespace (`POST /v1/namespaces`).
     *
     * @param array<string, mixed>|null $schema
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function createNamespace(string $name, ?array $schema = null, array $callOpts = []): array
    {
        self::validateNamespaceName($name);
        $body = ['namespace' => $name];
        if ($schema !== null) {
            $body['schema'] = $schema === [] ? new \stdClass() : $schema;
        }
        /** @var array<string, mixed> */
        return $this->transport->request('POST', '/v1/namespaces', $body, $callOpts);
    }

    /**
     * Deletes a namespace and all of its documents (`DELETE /v1/namespaces/{ns}`).
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function deleteNamespace(string $name, array $callOpts = []): array
    {
        self::validateNamespaceName($name);
        /** @var array<string, mixed> */
        return $this->transport->request('DELETE', '/v1/namespaces/' . rawurlencode($name), null, $callOpts);
    }

    /**
     * Configures the shard count (`1 <= $shards <= 256`) on an empty namespace before its first write.
     *
     * @param array<string, mixed> $callOpts
     *
     * @return array<string, mixed>
     */
    public function setShards(string $name, int $shards, array $callOpts = []): array
    {
        return $this->nativeNamespace($name)->setShards($shards, $callOpts);
    }

    /**
     * Calls any `/v1` route through the same auth, retry, and error pipeline.
     *
     * @param array<string, mixed> $callOpts
     */
    public function request(string $method, string $path, mixed $body = null, array $callOpts = []): mixed
    {
        return $this->transport->request($method, $path, $body, $callOpts);
    }

    private static function validateNamespaceName(string $name): void
    {
        if (trim($name) === '') {
            throw new KoshaConfigException('namespace name is empty');
        }
    }

    private static function env(string $name): ?string
    {
        $val = getenv($name);
        if (is_string($val) && $val !== '') {
            return $val;
        }
        if (isset($_ENV[$name]) && is_string($_ENV[$name]) && $_ENV[$name] !== '') {
            return $_ENV[$name];
        }
        if (isset($_SERVER[$name]) && is_string($_SERVER[$name]) && $_SERVER[$name] !== '') {
            return $_SERVER[$name];
        }
        return null;
    }
}
