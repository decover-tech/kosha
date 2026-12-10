# decover/kosha (PHP SDK)

Official PHP 8.1+ SDK for [Kosha](https://github.com/decover-tech/kosha) (BM25, kNN, and hybrid search). Implements the shared Kosha SDK contract ([`clients/SDK.md`](../SDK.md)) and normative retry policy ([`clients/conformance/RETRY.md`](../conformance/RETRY.md)).

## Install

```bash
composer require decover/kosha
```

Requires PHP 8.1+ with `ext-curl` and `ext-json`. Uses native cURL (with HTTP keep-alive and `curl_multi` bounded concurrency) by default, and includes a PSR-18 adapter (`Psr18Transport`) for Guzzle, Symfony HttpClient, or any PSR-18/PSR-17 client.

## Quickstart

```bash
export KOSHA_HOST=http://localhost:8080
export KOSHA_API_KEY=sk-kosha-dev
```

```php
<?php

declare(strict_types=1);

require __DIR__ . '/vendor/autoload.php';

use Decover\Kosha\F;
use Decover\Kosha\Kosha;

$kosha = Kosha::fromEnv(); // reads KOSHA_HOST and KOSHA_API_KEY
$docs = $kosha->namespace('demo', types: ['status' => 'keyword']);

$docs->create();
$docs->upsert([
    ['id' => '1', 'title' => 'breach of contract', 'status' => 'open', 'year' => 2024],
    ['id' => '2', 'title' => 'merger antitrust review', 'status' => 'closed', 'year' => 2023],
]);

$result = $docs->search('breach', [
    'filter' => F::eq('status', 'open'),
    'limit' => 5,
]);

foreach ($result['hits'] as $hit) {
    printf("%s %.3f %s\n", $hit['id'], $hit['score'], $hit['document']['title']);
}
```

## PSR-18 Transport (Laravel / Symfony / Guzzle)

Inject any PSR-18 `ClientInterface` with PSR-17 request and stream factories:

```php
use Decover\Kosha\Kosha;
use Decover\Kosha\Psr18Transport;

$transport = new Psr18Transport($psr18Client, $requestFactory, $streamFactory);
$kosha = new Kosha(
    baseUrl: 'https://kosha.example.com',
    apiKey: 'sk-...',
    transport: $transport,
);
```

## Features

- **Ordinary documents:** Plain PHP associative arrays with automatic type inference (`DateTimeInterface`, numeric vectors `>= 8` dims, nested JSON objects/lists) and per-handle type overrides (`types: ['status' => 'keyword', ...]`).
- **Native escape hatch:** `$ns->native()` exposes raw `/v1` wire field arrays and OpenAPI-generated schema metadata (`Decover\Kosha\Generated\WireModels`).
- **Lexical, semantic, and hybrid search:** `search()`, `semanticSearch()`, `hybridSearch()`, `count()`, `aggregate()`, and `Kosha::NATURAL_LANGUAGE_SCHEMA`.
- **Bulk, cursor pagination, and fan-out:** `bulkUpsert()` (UTF-8 byte & count batching with duplicate-ID coalescing and ordering barriers), `iterate()` (`\Generator` over `search_after` cursors), and `searchMany()` (bounded `curl_multi` concurrency up to 32 with per-query error isolation).
- **Resilient transport:** Normative retry policy (`RETRY.md`) honoring body `retryable`, `details.outcome == "unknown"`, `retry_after_ms`, `Retry-After`, exact idempotency rules, `maxRetryAfterMs` (30s), and `totalBudgetMs` (60s).

## Development

```bash
# Regenerate wire models from api/openapi/v1/kosha.openapi.json
python3 tools/gen_types.py ../../api/openapi/v1/kosha.openapi.json src/Generated/WireModels.php

# Install dev dependencies and run unit + shared SDK fixture tests
composer install
vendor/bin/phpunit

# Validate composer.json strictly
composer validate --strict

# Live conformance suite (requires KOSHA_CONFORMANCE_URL)
KOSHA_CONFORMANCE_URL=http://127.0.0.1:18081 \
KOSHA_CONFORMANCE_CONTROL=http://127.0.0.1:18091 \
vendor/bin/phpunit tests/ConformanceTest.php
```

## Releasing

Tag `clients/php/vX.Y.Z` after updating `Kosha::VERSION` in `src/Kosha.php` and adding an entry in `CHANGELOG.md`. Packagist derives release versions from git tags.
