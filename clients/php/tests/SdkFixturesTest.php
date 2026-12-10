<?php

declare(strict_types=1);

namespace Decover\Kosha\Tests;

use Decover\Kosha\BulkException;
use Decover\Kosha\CurlTransport;
use Decover\Kosha\Documents;
use Decover\Kosha\F;
use Decover\Kosha\Generated\WireModels;
use Decover\Kosha\HttpResponse;
use Decover\Kosha\HttpTransportInterface;
use Decover\Kosha\Kosha;
use Decover\Kosha\KoshaConfigException;
use Decover\Kosha\KoshaConnectionException;
use Decover\Kosha\KoshaException;
use Decover\Kosha\KoshaTimeoutException;
use Decover\Kosha\Paginator;
use Decover\Kosha\Psr18Transport;
use Decover\Kosha\RetryPolicy;
use PHPUnit\Framework\TestCase;
use Psr\Http\Client\ClientInterface;
use Psr\Http\Client\NetworkExceptionInterface;
use Psr\Http\Message\RequestFactoryInterface;
use Psr\Http\Message\RequestInterface;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\StreamFactoryInterface;
use Psr\Http\Message\StreamInterface;
use Psr\Http\Message\UriInterface;

final class SdkFixturesTest extends TestCase
{
    private static function conformanceSdkDir(): string
    {
        return dirname(__DIR__, 2) . '/conformance/sdk';
    }

    // -------------------------------------------------------------------------
    // Shared offline fixtures: clients/conformance/sdk/documents.json & results.json
    // -------------------------------------------------------------------------

    public function testSharedDocumentEncodeFixtures(): void
    {
        $raw = file_get_contents(self::conformanceSdkDir() . '/documents.json');
        self::assertIsString($raw);
        /** @var array<string, mixed> $fixtures */
        $fixtures = json_decode($raw, true, 512, JSON_THROW_ON_ERROR);

        $cases = $fixtures['encode'];
        self::assertNotEmpty($cases);

        foreach ($cases as $case) {
            $name = $case['name'];
            $doc = $case['document'];
            $types = $case['types'] ?? [];
            $partial = (bool) ($case['partial'] ?? false);

            $encoded = Documents::encodeDocument($doc, $types, $partial);
            $gotFields = array_map(
                static fn (array $f): array => [$f['name'], $f['field_type'], $f['value']],
                $encoded['fields'],
            );
            $wantFields = $case['fields'];

            usort($gotFields, static fn (array $a, array $b): int => strcmp($a[0], $b[0]));
            usort($wantFields, static fn (array $a, array $b): int => strcmp($a[0], $b[0]));

            self::assertSame($wantFields, $gotFields, "encode fixture failed: {$name}");
        }
    }

    public function testSharedDocumentEncodeErrorFixtures(): void
    {
        $raw = file_get_contents(self::conformanceSdkDir() . '/documents.json');
        self::assertIsString($raw);
        /** @var array<string, mixed> $fixtures */
        $fixtures = json_decode($raw, true, 512, JSON_THROW_ON_ERROR);

        $cases = $fixtures['encode_errors'];
        self::assertNotEmpty($cases);

        foreach ($cases as $case) {
            $name = $case['name'];
            $doc = $case['document'];
            $types = $case['types'] ?? [];
            $partial = (bool) ($case['partial'] ?? false);

            $threw = false;
            try {
                Documents::encodeDocument($doc, $types, $partial);
            } catch (KoshaConfigException) {
                $threw = true;
            }
            self::assertTrue($threw, "encode_errors fixture did not throw KoshaConfigException: {$name}");
        }
    }

    public function testSharedDocumentDecodeFixtures(): void
    {
        $raw = file_get_contents(self::conformanceSdkDir() . '/documents.json');
        self::assertIsString($raw);
        /** @var array<string, mixed> $fixtures */
        $fixtures = json_decode($raw, true, 512, JSON_THROW_ON_ERROR);

        $cases = $fixtures['decode'];
        self::assertNotEmpty($cases);

        foreach ($cases as $case) {
            $fields = array_map(
                static fn (array $f): array => ['name' => $f[0], 'field_type' => $f[1], 'value' => $f[2]],
                $case['fields'],
            );
            $decoded = Documents::decodeFields($case['doc_id'], $fields);
            self::assertSame($case['document'], $decoded, "decode fixture failed: {$case['name']}");
        }
    }

    public function testSharedSearchResultFixtures(): void
    {
        $raw = file_get_contents(self::conformanceSdkDir() . '/results.json');
        self::assertIsString($raw);
        /** @var array<string, mixed> $fixtures */
        $fixtures = json_decode($raw, true, 512, JSON_THROW_ON_ERROR);

        $cases = $fixtures['cases'];
        self::assertNotEmpty($cases);

        foreach ($cases as $case) {
            $decoded = Documents::decodeSearch($case['wire']);
            self::assertSame(
                self::canonicalize($case['result']),
                self::canonicalize($decoded),
                "results fixture failed: {$case['name']}",
            );
        }
    }

    private static function canonicalize(mixed $value): mixed
    {
        if (!is_array($value)) {
            return $value;
        }
        if (array_is_list($value)) {
            return array_map([self::class, 'canonicalize'], $value);
        }
        ksort($value);
        foreach ($value as $k => $v) {
            $value[$k] = self::canonicalize($v);
        }
        return $value;
    }

    // -------------------------------------------------------------------------
    // Additional document encoding/decoding edge cases
    // -------------------------------------------------------------------------

    public function testDocumentEdgeCasesDatesFloatsGeoMultiVectorAndInvalidValues(): void
    {
        $dtUtc = new \DateTimeImmutable('2024-06-15T12:30:00Z');
        $dtOffset = new \DateTimeImmutable('2024-06-15T14:30:00+02:00');

        $encoded = Documents::encodeDocument(
            [
                'id' => 'd1',
                'at' => $dtUtc,
                'at_offset' => $dtOffset,
                'whole_float' => 2024.0,
                'neg_zero' => -0.0,
                'geo' => ['lat' => 37.77, 'lon' => -122.42],
                'colbert' => [[0.5, 1.0], [0.25, 0.0]],
                'empty_obj' => new \stdClass(),
            ],
            ['geo' => 'geo_point', 'colbert' => 'vector'],
        );

        $byName = [];
        foreach ($encoded['fields'] as $f) {
            $byName[$f['name']] = [$f['field_type'], $f['value']];
        }

        self::assertSame(['Date', '2024-06-15T12:30:00Z'], $byName['at']);
        self::assertSame(['Date', '2024-06-15T14:30:00+02:00'], $byName['at_offset']);
        self::assertSame(['Float', '2024'], $byName['whole_float']);
        self::assertSame(['Float', '0'], $byName['neg_zero']);
        self::assertSame(['GeoPoint', '{"lat":37.77,"lon":-122.42}'], $byName['geo']);
        self::assertSame(['Vector', '[[0.5,1],[0.25,0]]'], $byName['colbert']);
        self::assertSame(['Keyword', '{}'], $byName['empty_obj']);

        foreach ([NAN, INF, -INF] as $bad) {
            try {
                Documents::encodeDocument(['id' => 'x', 'n' => $bad]);
                self::fail('Expected KoshaConfigException for non-finite float');
            } catch (KoshaConfigException) {
                $this->addToAssertionCount(1);
            }

            try {
                Documents::encodeDocument(['id' => 'x', 'v' => [1, 2, 3, 4, 5, 6, 7, $bad]]);
                self::fail('Expected KoshaConfigException for non-finite vector element');
            } catch (KoshaConfigException) {
                $this->addToAssertionCount(1);
            }
        }

        try {
            Documents::encodeDocument(['id' => 'x', 'obj' => new \ArrayObject()]);
            self::fail('Expected KoshaConfigException for arbitrary object');
        } catch (KoshaConfigException) {
            $this->addToAssertionCount(1);
        }
    }

    // -------------------------------------------------------------------------
    // Generated WireModels check
    // -------------------------------------------------------------------------

    public function testGeneratedWireModelsMetadata(): void
    {
        self::assertNotSame('', WireModels::OPENAPI_VERSION);
        self::assertContains('v1Document', WireModels::schemaNames());
        self::assertContains('v1ErrorResponse', WireModels::schemaNames());
        self::assertArrayHasKey('fields', WireModels::SCHEMA_FIELDS['v1Document']);
        self::assertSame(['strong', 'eventual'], WireModels::enumValues('KoshaServiceSearchBody.consistency'));
        self::assertSame('namespace_not_found', WireModels::V1_ERROR_RESPONSE_CODE_NAMESPACE_NOT_FOUND);
    }

    // -------------------------------------------------------------------------
    // Client config & environment fallback
    // -------------------------------------------------------------------------

    public function testClientEnvFallbackAndValidation(): void
    {
        $prevHost = getenv('KOSHA_HOST');
        $prevKey = getenv('KOSHA_API_KEY');

        try {
            putenv('KOSHA_HOST=https://env.kosha.example');
            putenv('KOSHA_API_KEY=sk-env-key');

            $mock = new MockHttpTransport([
                new HttpResponse(200, [], '{"tenant":"t1"}'),
                new HttpResponse(200, [], '{"tenant":"t2"}'),
            ]);

            $envClient = Kosha::fromEnv(transport: $mock);
            self::assertSame(['tenant' => 't1'], $envClient->whoami());
            self::assertSame('https://env.kosha.example/v1/whoami', $mock->calls[0]['url']);
            self::assertSame('Bearer sk-env-key', $mock->calls[0]['headers']['Authorization']);

            // Explicit overrides env
            $explicit = new Kosha(baseUrl: 'http://explicit.local:8080/', apiKey: 'sk-explicit', transport: $mock);
            self::assertSame(['tenant' => 't2'], $explicit->whoami());
            self::assertSame('http://explicit.local:8080/v1/whoami', $mock->calls[1]['url']);
            self::assertSame('Bearer sk-explicit', $mock->calls[1]['headers']['Authorization']);

            // Explicit empty key fails even if env has a key
            try {
                new Kosha(baseUrl: 'http://localhost:8080', apiKey: '');
                self::fail('Expected KoshaConfigException for empty apiKey');
            } catch (KoshaConfigException) {
                $this->addToAssertionCount(1);
            }

            // Invalid scheme
            try {
                new Kosha(baseUrl: 'ftp://localhost:8080', apiKey: 'sk-test');
                self::fail('Expected KoshaConfigException for invalid URL scheme');
            } catch (KoshaConfigException) {
                $this->addToAssertionCount(1);
            }

            // Non-positive timeout
            try {
                new Kosha(baseUrl: 'http://localhost:8080', apiKey: 'sk-test', timeoutMs: 0);
                self::fail('Expected KoshaConfigException for zero timeout');
            } catch (KoshaConfigException) {
                $this->addToAssertionCount(1);
            }

            // Unknown retry key
            try {
                new Kosha(baseUrl: 'http://localhost:8080', apiKey: 'sk-test', retry: ['nope' => 1]);
                self::fail('Expected KoshaConfigException for unknown retry key');
            } catch (KoshaConfigException) {
                $this->addToAssertionCount(1);
            }
        } finally {
            putenv($prevHost === false ? 'KOSHA_HOST' : "KOSHA_HOST={$prevHost}");
            putenv($prevKey === false ? 'KOSHA_API_KEY' : "KOSHA_API_KEY={$prevKey}");
        }
    }

    // -------------------------------------------------------------------------
    // RETRY.md normative policy tests
    // -------------------------------------------------------------------------

    public function testIdempotencyTable(): void
    {
        self::assertTrue(RetryPolicy::isIdempotent('GET', '/v1/namespaces'));
        self::assertTrue(RetryPolicy::isIdempotent('HEAD', '/v1/whoami'));
        self::assertTrue(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/search'));
        self::assertTrue(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/exists'));
        self::assertTrue(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/documents'));
        self::assertTrue(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/replace'));
        self::assertTrue(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/delete'));
        self::assertTrue(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/flush'));
        self::assertTrue(RetryPolicy::isIdempotent('DELETE', '/v1/namespaces/docs'));
        self::assertTrue(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/search?pretty=true'));

        self::assertFalse(RetryPolicy::isIdempotent('POST', '/v1/namespaces'));
        self::assertFalse(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/schema'));
        self::assertFalse(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/shards'));
        self::assertFalse(RetryPolicy::isIdempotent('POST', '/v1/namespaces/docs/branch'));
        self::assertFalse(RetryPolicy::isIdempotent('DELETE', '/v1/namespaces/docs/branch'));
        self::assertFalse(RetryPolicy::isIdempotent('POST', '/v1/unknown/route'));
    }

    public function testRetryUnknownOutcomeOverrideAndBodyRetryablePrecedence(): void
    {
        $sleeps = [];
        $nowNs = 0;
        $clock = static function () use (&$nowNs): int {
            return $nowNs;
        };
        $sleeper = static function (int $ms) use (&$sleeps, &$nowNs): void {
            $sleeps[] = $ms;
            $nowNs += $ms * 1_000_000;
        };

        // 1) 429 with body retryable: false -> tried ONCE (body wins over status)
        $mock = new MockHttpTransport([
            new HttpResponse(429, [], '{"error":"quota","code":"namespace_quota_exceeded","retryable":false,"request_id":"r1"}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        try {
            $client->namespace('docs')->search('x');
            self::fail('Expected KoshaException');
        } catch (KoshaException $e) {
            self::assertSame(429, $e->status);
            self::assertSame('namespace_quota_exceeded', $e->codeName);
            self::assertFalse($e->retryable);
            self::assertSame('r1', $e->requestId);
            self::assertSame(1, $e->attempts);
        }
        self::assertCount(1, $mock->calls);

        // 2) details.outcome == "unknown" with retryable: true on NON-idempotent createNamespace -> NOT retried
        $mock = new MockHttpTransport([
            new HttpResponse(503, [], '{"error":"unreachable","code":"unavailable","retryable":true,"retry_after_ms":10,"details":{"outcome":"unknown"}}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        try {
            $client->createNamespace('docs');
            self::fail('Expected KoshaException');
        } catch (KoshaException $e) {
            self::assertSame(503, $e->status);
            self::assertSame(1, $e->attempts);
        }
        self::assertCount(1, $mock->calls);

        // 3) details.outcome == "unknown" with retryable: false on IDEMPOTENT flush -> RETRIED and succeeds
        $mock = new MockHttpTransport([
            new HttpResponse(503, [], '{"error":"unreachable","code":"unavailable","retryable":false,"details":{"outcome":"unknown"}}'),
            new HttpResponse(200, [], '{}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        $client->namespace('docs')->flush();
        self::assertCount(2, $mock->calls);
        self::assertSame('{}', $mock->calls[0]['body']);
        self::assertSame('{}', $mock->calls[1]['body']);

        // 4) details.outcome == "unknown" on non-idempotent createNamespace WITH retryNonIdempotent: true -> RETRIED
        $mock = new MockHttpTransport([
            new HttpResponse(503, [], '{"error":"unreachable","code":"unavailable","retryable":false,"details":{"outcome":"unknown"}}'),
            new HttpResponse(200, [], '{"namespace":"docs"}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        $client->createNamespace('docs', callOpts: ['retryNonIdempotent' => true]);
        self::assertCount(2, $mock->calls);
    }

    public function testRetryAfterPrecedenceMaxRetryAfterAndTotalBudget(): void
    {
        $sleeps = [];
        $nowNs = 0;
        $clock = static function () use (&$nowNs): int {
            return $nowNs;
        };
        $sleeper = static function (int $ms) use (&$sleeps, &$nowNs): void {
            $sleeps[] = $ms;
            $nowNs += $ms * 1_000_000;
        };

        // retry_after_ms in body beats Retry-After header; adds 0..99ms jitter
        $mock = new MockHttpTransport([
            new HttpResponse(429, ['Retry-After' => '5'], '{"error":"slow","retryable":true,"retry_after_ms":400}'),
            new HttpResponse(200, [], '{"namespaces":[]}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        $client->listNamespaces();
        self::assertCount(1, $sleeps);
        self::assertGreaterThanOrEqual(400, $sleeps[0]);
        self::assertLessThan(500, $sleeps[0]);

        // Retry-After > maxRetryAfterMs (30s) -> immediate abort with 0 sleeps
        $sleeps = [];
        $mock = new MockHttpTransport([
            new HttpResponse(429, ['Retry-After' => '120'], '{"error":"later"}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        try {
            $client->listNamespaces();
            self::fail('Expected KoshaException');
        } catch (KoshaException $e) {
            self::assertSame(429, $e->status);
            self::assertSame(120000, $e->retryAfterMs);
            self::assertSame(1, $e->attempts);
        }
        self::assertSame([], $sleeps);

        // totalBudgetMs pre-sleep check -> immediate abort without sleeping
        $sleeps = [];
        $mock = new MockHttpTransport([
            new HttpResponse(503, [], '{"error":"busy","code":"unavailable","retryable":true,"retry_after_ms":1000}'),
        ]);
        $client = new Kosha(
            'http://mock.local',
            'sk-test',
            retry: ['totalBudgetMs' => 500],
            transport: $mock,
            sleeper: $sleeper,
            clockNs: $clock,
        );
        try {
            $client->listNamespaces();
            self::fail('Expected KoshaException');
        } catch (KoshaException $e) {
            self::assertSame(503, $e->status);
            self::assertSame(1, $e->attempts);
        }
        self::assertSame([], $sleeps);

        // HTTP-date Retry-After parsing
        $nowMs = 1_700_000_000_000;
        $futureDate = gmdate('D, d M Y H:i:s', 1_700_000_005) . ' GMT';
        self::assertSame(5000, RetryPolicy::parseRetryAfter($futureDate, $nowMs));
        self::assertSame(3000, RetryPolicy::parseRetryAfter('3', $nowMs));
        self::assertNull(RetryPolicy::parseRetryAfter('1.5', $nowMs));
    }

    public function testRetryTransportErrorsAndByteForBytePayloadReplay(): void
    {
        $sleeps = [];
        $nowNs = 0;
        $clock = static function () use (&$nowNs): int {
            return $nowNs;
        };
        $sleeper = static function (int $ms) use (&$sleeps, &$nowNs): void {
            $sleeps[] = $ms;
            $nowNs += $ms * 1_000_000;
        };

        // Rule 3: beforeWrite connection error IS retried for non-idempotent createNamespace
        $mock = new MockHttpTransport([
            new KoshaConnectionException('connection refused', beforeWrite: true),
            new HttpResponse(200, [], '{"namespace":"docs"}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        $client->createNamespace('docs', ['default_operator' => 'or']);
        self::assertCount(2, $mock->calls);
        self::assertSame($mock->calls[0]['body'], $mock->calls[1]['body']);

        // Rule 4: timeout NOT retried for non-idempotent createNamespace
        $mock = new MockHttpTransport([
            new KoshaTimeoutException('timed out'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        try {
            $client->createNamespace('docs');
            self::fail('Expected KoshaTimeoutException');
        } catch (KoshaTimeoutException $e) {
            self::assertSame('transport', $e->kind());
            self::assertSame(1, $e->attempts);
        }

        // Rule 4: timeout IS retried for idempotent search
        $mock = new MockHttpTransport([
            new KoshaTimeoutException('timed out'),
            new HttpResponse(200, [], '{"results":[],"total_hits":0,"total_hits_relation":"eq"}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        $res = $client->namespace('docs')->search('hello');
        self::assertSame(0, $res['total']);
        self::assertCount(2, $mock->calls);
        self::assertSame($mock->calls[0]['body'], $mock->calls[1]['body']);

        // Rule 2: bare 502 retried for idempotent, NOT for non-idempotent
        $mock = new MockHttpTransport([
            new HttpResponse(502, [], 'bad gateway'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock, sleeper: $sleeper, clockNs: $clock);
        try {
            $client->setShards('docs', 4);
            self::fail('Expected KoshaException');
        } catch (KoshaException $e) {
            self::assertSame(502, $e->status);
            self::assertSame(1, $e->attempts);
        }

        // X-Request-Id header & deprecated reason fallback
        $err = KoshaException::fromResponse(
            429,
            ['error' => 'slow down', 'reason' => 'tenant_qps_exceeded'],
            ['X-Request-Id' => 'hdr-req-42'],
            500,
        );
        self::assertSame('tenant_qps_exceeded', $err->codeName);
        self::assertSame('hdr-req-42', $err->requestId);
        self::assertSame(500, $err->retryAfterMs);
    }

    // -------------------------------------------------------------------------
    // PSR-18 Transport Adapter tests
    // -------------------------------------------------------------------------

    public function testPsr18TransportAdapter(): void
    {
        $psrClient = new FakePsr18Client([
            new FakePsr7Response(200, ['X-Test' => ['ok']], '{"tenant":"psr-tenant"}'),
            new FakePsr18NetworkException('cURL error 7: Failed to connect: connection refused'),
            new FakePsr7Response(200, [], '{"namespace":"psr-ns"}'),
            new FakePsr18NetworkException('Operation timed out after 500 milliseconds'),
        ]);
        $factory = new FakePsr17Factory();
        $transport = new Psr18Transport($psrClient, $factory, $factory);

        $sleeper = static function (int $ms): void {
        };
        $client = new Kosha('https://psr.kosha.example', 'sk-psr', transport: $transport, sleeper: $sleeper);

        $me = $client->whoami(['headers' => ['X-Custom' => 'abc']]);
        self::assertSame(['tenant' => 'psr-tenant'], $me);
        self::assertSame('GET', $psrClient->sent[0]->getMethod());
        self::assertSame('https://psr.kosha.example/v1/whoami', (string) $psrClient->sent[0]->getUri());
        self::assertSame('Bearer sk-psr', $psrClient->sent[0]->getHeaderLine('Authorization'));
        self::assertSame('abc', $psrClient->sent[0]->getHeaderLine('X-Custom'));

        // Connection refused is classified beforeWrite=true -> retries non-idempotent createNamespace
        $client->createNamespace('psr-ns');
        self::assertCount(3, $psrClient->sent);
        self::assertSame('{"namespace":"psr-ns"}', (string) $psrClient->sent[2]->getBody());

        // Timeout is classified KoshaTimeoutException -> not retried for createNamespace
        try {
            $client->createNamespace('psr-ns-2');
            self::fail('Expected KoshaTimeoutException');
        } catch (KoshaTimeoutException $e) {
            self::assertSame(1, $e->attempts);
        }
    }

    // -------------------------------------------------------------------------
    // Real CurlTransport + curl_multi local HTTP server test
    // -------------------------------------------------------------------------

    public function testCurlTransportSendAndSendMultiAgainstLocalServer(): void
    {
        $script = <<<'PY'
import json, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass
    def do_POST(self):
        n = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(n).decode("utf-8")) if n else {}
        q = body.get("query_text", "")
        if q == "slow":
            time.sleep(0.5)
        if q == "fail":
            payload = json.dumps({"error": "bad", "code": "invalid_query", "retryable": False}).encode()
            self.send_response(400)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        if q.startswith("multi-"):
            time.sleep(0.05)
        payload = json.dumps({
            "results": [{"doc_id": f"id-{q}", "score": 1.5, "fields": [{"name": "q", "field_type": "Text", "value": q}]}],
            "total_hits": 1,
            "total_hits_relation": "eq",
        }).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
print(srv.server_address[1], flush=True)
srv.serve_forever()
PY;

        $descriptors = [
            0 => ['pipe', 'r'],
            1 => ['pipe', 'w'],
            2 => ['pipe', 'w'],
        ];
        $proc = proc_open(['python3', '-u', '-c', $script], $descriptors, $pipes);
        self::assertIsResource($proc);

        try {
            fclose($pipes[0]);
            $portLine = fgets($pipes[1]);
            self::assertIsString($portLine);
            $port = (int) trim($portLine);
            self::assertGreaterThan(0, $port);

            $client = new Kosha("http://127.0.0.1:{$port}", 'sk-local', timeoutMs: 2000, transport: new CurlTransport());
            $ns = $client->namespace('demo');

            // Single send()
            $single = $ns->search('hello');
            self::assertSame('id-hello', $single['hits'][0]['id']);

            // Concurrent searchMany() using curl_multi: preserves order and isolates per-query failures
            $outcomes = $ns->searchMany(['multi-a', 'fail', 'multi-b', 'multi-c'], concurrency: 4);
            self::assertCount(4, $outcomes);
            self::assertTrue($outcomes[0]['ok']);
            self::assertSame('id-multi-a', $outcomes[0]['result']['hits'][0]['id']);
            self::assertFalse($outcomes[1]['ok']);
            self::assertSame(400, $outcomes[1]['error']->status);
            self::assertSame('invalid_query', $outcomes[1]['error']->codeName);
            self::assertTrue($outcomes[2]['ok']);
            self::assertSame('id-multi-b', $outcomes[2]['result']['hits'][0]['id']);
            self::assertTrue($outcomes[3]['ok']);
            self::assertSame('id-multi-c', $outcomes[3]['result']['hits'][0]['id']);

            // Per-call timeout via CurlTransport
            try {
                $ns->search('slow', callOpts: ['timeoutMs' => 120, 'maxAttempts' => 1]);
                self::fail('Expected KoshaTimeoutException');
            } catch (KoshaTimeoutException $e) {
                self::assertSame('transport', $e->kind());
                self::assertSame(1, $e->attempts);
            }
        } finally {
            fclose($pipes[1]);
            fclose($pipes[2]);
            proc_terminate($proc);
            proc_close($proc);
        }
    }

    // -------------------------------------------------------------------------
    // BulkIndexer tests: UTF-8 byte cap, dedup, barrier, error modes
    // -------------------------------------------------------------------------

    public function testBulkUtf8ByteCapMatchesConformanceSpec(): void
    {
        // Mirrors cases/bulk.json `bulk.byte_cap_body`: 30 docs * 255 UTF-8 bytes, cap 4096 -> 2 batches of 15
        $docs = [];
        for ($i = 0; $i < 30; $i++) {
            $docs[] = [
                'id' => sprintf('u%02d', $i),
                'fields' => [
                    [
                        'name' => 'title',
                        'field_type' => 'Text',
                        'value' => sprintf('検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト検索エンジンのテスト %03d', $i),
                    ],
                ],
            ];
        }

        $mock = new MockHttpTransport([
            new HttpResponse(200, [], '{"indexed_count":15}'),
            new HttpResponse(200, [], '{"indexed_count":15}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock);
        $res = $client->nativeNamespace('ns')->bulkIndex($docs, [
            'maxBytesPerBatch' => 4096,
            'concurrency' => 1,
            'onError' => 'continue',
        ]);

        self::assertSame(30, $res->indexed);
        self::assertSame(2, $res->batches);
        self::assertSame([], $res->failures);
        self::assertCount(2, $mock->calls);
        self::assertLessThanOrEqual(4096, strlen((string) $mock->calls[0]['body']));
        self::assertLessThanOrEqual(4096, strlen((string) $mock->calls[1]['body']));
        self::assertSame(3855, strlen((string) $mock->calls[0]['body']));
    }

    public function testBulkDuplicateCoalescingStopAndContinueModes(): void
    {
        // Within-batch duplicate coalescing (last wins) + numeric string ID safety ("01" vs "1")
        $mock = new MockHttpTransport([
            new HttpResponse(200, [], '{"indexed_count":2}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock);
        $res = $client->namespace('ns')->bulkUpsert([
            ['id' => '01', 'title' => 'first'],
            ['id' => '1', 'title' => 'distinct'],
            ['id' => '01', 'title' => 'second'],
        ], ['maxDocsPerBatch' => 10, 'concurrency' => 1]);

        self::assertSame(2, $res->indexed);
        self::assertSame(1, $res->batches);
        $sent = json_decode((string) $mock->calls[0]['body'], true, 512, JSON_THROW_ON_ERROR);
        self::assertCount(2, $sent['documents']);
        self::assertSame('01', $sent['documents'][0]['id']);
        self::assertSame('second', $sent['documents'][0]['fields'][0]['value']);
        self::assertSame('1', $sent['documents'][1]['id']);

        // onError: 'stop' throws BulkException carrying BulkResult
        $mock = new MockHttpTransport([
            new HttpResponse(200, [], '{"indexed_count":1}'),
            new HttpResponse(413, [], '{"error":"too big","code":"payload_too_large","retryable":false}'),
            new HttpResponse(200, [], '{"indexed_count":1}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock);
        try {
            $client->namespace('ns')->bulkUpsert(
                [['id' => 'a', 't' => '1'], ['id' => 'b', 't' => '2'], ['id' => 'c', 't' => '3']],
                ['maxDocsPerBatch' => 1, 'concurrency' => 1, 'onError' => 'stop'],
            );
            self::fail('Expected BulkException');
        } catch (BulkException $e) {
            self::assertSame(413, $e->status);
            self::assertSame('payload_too_large', $e->codeName);
            self::assertSame(1, $e->result->indexed);
            self::assertSame(2, $e->result->batches);
            self::assertSame(['b'], $e->result->failedIds());
        }
        // Stopped after batch 1 failed; batch 2 ('c') was never sent
        self::assertCount(2, $mock->calls);

        // onError: 'continue' runs all batches and reports failures
        $mock = new MockHttpTransport([
            new HttpResponse(200, [], '{"indexed_count":1}'),
            new HttpResponse(413, [], '{"error":"too big","code":"payload_too_large","retryable":false}'),
            new HttpResponse(200, [], '{"indexed_count":1}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock);
        $res = $client->namespace('ns')->bulkUpsert(
            [['id' => 'a', 't' => '1'], ['id' => 'b', 't' => '2'], ['id' => 'c', 't' => '3']],
            ['maxDocsPerBatch' => 1, 'concurrency' => 1, 'onError' => 'continue'],
        );
        self::assertSame(2, $res->indexed);
        self::assertSame(3, $res->batches);
        self::assertSame(['b'], $res->failedIds());

        // Replacement exceeding maxBytesPerBatch drops earlier occurrence and stays under byte cap
        $mock = new MockHttpTransport([
            new HttpResponse(200, [], '{"indexed_count":1}'),
            new HttpResponse(200, [], '{"indexed_count":1}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock);
        $res = $client->nativeNamespace('ns')->bulkIndex(
            [
                ['id' => 'a', 'fields' => [['name' => 't', 'field_type' => 'Text', 'value' => '1']]],
                ['id' => 'b', 'fields' => [['name' => 't', 'field_type' => 'Text', 'value' => '2']]],
                ['id' => 'a', 'fields' => [['name' => 't', 'field_type' => 'Text', 'value' => str_repeat('z', 100)]]],
            ],
            ['maxBytesPerBatch' => 200, 'concurrency' => 1],
        );
        self::assertSame(2, $res->indexed);
        self::assertSame(2, $res->batches);
        self::assertCount(2, $mock->calls);
        self::assertLessThanOrEqual(200, strlen((string) $mock->calls[0]['body']));
        self::assertLessThanOrEqual(200, strlen((string) $mock->calls[1]['body']));
        // Earlier 'a' was dropped from batch 1 (only 'b' sent), and larger 'a' went in batch 2
        $b1 = json_decode((string) $mock->calls[0]['body'], true, 512, JSON_THROW_ON_ERROR);
        $b2 = json_decode((string) $mock->calls[1]['body'], true, 512, JSON_THROW_ON_ERROR);
        self::assertSame(['b'], array_column($b1['documents'], 'id'));
        self::assertSame(['a'], array_column($b2['documents'], 'id'));

        // Duplicate-ID ordering barrier with concurrency > 1: batch with 'x' v1 flushes before 'x' v2
        $mock = new MockHttpTransport([
            new HttpResponse(200, [], '{"indexed_count":1}'),
            new HttpResponse(200, [], '{"indexed_count":1}'),
            new HttpResponse(200, [], '{"indexed_count":1}'),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock);
        $res = $client->nativeNamespace('ns')->bulkIndex(
            [
                ['id' => 'x', 'fields' => [['name' => 'v', 'field_type' => 'Text', 'value' => 'v1']]],
                ['id' => 'y', 'fields' => [['name' => 'v', 'field_type' => 'Text', 'value' => 'v1']]],
                ['id' => 'x', 'fields' => [['name' => 'v', 'field_type' => 'Text', 'value' => 'v2']]],
            ],
            ['maxDocsPerBatch' => 1, 'concurrency' => 2],
        );
        self::assertSame(3, $res->indexed);
        self::assertSame(3, $res->batches);
        $callDocs = array_map(
            static fn (array $c): array => json_decode((string) $c['body'], true, 512, JSON_THROW_ON_ERROR)['documents'][0],
            $mock->calls,
        );
        self::assertSame('v1', $callDocs[0]['fields'][0]['value']);
        self::assertSame('v2', $callDocs[2]['fields'][0]['value']);
    }

    public function testCurlTransportConnectionRefusedRetriesBeforeWrite(): void
    {
        // Bind and immediately close an ephemeral port to obtain an unused localhost port.
        $sock = stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr);
        self::assertNotFalse($sock);
        $name = stream_socket_get_name($sock, false);
        fclose($sock);
        self::assertIsString($name);
        $port = (int) substr($name, strrpos($name, ':') + 1);

        $sleeps = [];
        $client = new Kosha(
            "http://127.0.0.1:{$port}",
            'sk-local',
            timeoutMs: 500,
            retry: new RetryPolicy(maxAttempts: 2, baseDelayMs: 5, maxDelayMs: 10),
            transport: new CurlTransport(),
            sleeper: static function (int $ms) use (&$sleeps): void {
                $sleeps[] = $ms;
            },
        );

        try {
            // Non-idempotent createNamespace STILL retries on connection refused (RETRY.md rule 3)
            $client->createNamespace('docs');
            self::fail('Expected KoshaConnectionException');
        } catch (KoshaConnectionException $e) {
            self::assertTrue($e->beforeWrite);
            self::assertSame('transport', $e->kind());
            self::assertSame(2, $e->attempts);
        }
        self::assertCount(1, $sleeps);
    }

    // -------------------------------------------------------------------------
    // Paginator & iterate tests
    // -------------------------------------------------------------------------

    public function testPaginatorListSortCursorAndMultiPageIterate(): void
    {
        // Multi-valued JSON list sort value: pure lexicographical comparison
        self::assertSame('10', Paginator::sortValueOf('["2","10","9"]', false));
        self::assertSame('9', Paginator::sortValueOf('["2","10","9"]', true));
        self::assertSame('j1', Paginator::sortValueOf('["k2","j1"]', false));
        self::assertSame('k2', Paginator::sortValueOf('["k2","j1"]', true));
        self::assertSame('', Paginator::sortValueOf('[]', false));
        self::assertSame('plain', Paginator::sortValueOf('plain', false));

        // Eager rejection of offset/rerank/highlight without sending requests
        $mock = new MockHttpTransport([]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock);
        $ns = $client->namespace('docs');

        foreach ([['offset' => 5], ['rerank' => ['field' => 'body']], ['highlight' => ['title']], ['limit' => 5]] as $bad) {
            try {
                $ns->iterate('q', $bad);
                self::fail('Expected KoshaConfigException');
            } catch (KoshaConfigException) {
                $this->addToAssertionCount(1);
            }
        }
        self::assertCount(0, $mock->calls);

        // Multi-page iteration with sort field preserved in source_includes / stripped from source_excludes
        $mock = new MockHttpTransport([
            new HttpResponse(200, [], json_encode([
                'results' => [
                    ['doc_id' => 'd1', 'score' => 1.0, 'fields' => [['name' => 'tag', 'field_type' => 'Keyword', 'value' => '["b","a"]']]],
                    ['doc_id' => 'd2', 'score' => 1.0, 'fields' => [['name' => 'tag', 'field_type' => 'Keyword', 'value' => '["c","b"]']]],
                ],
                'total_hits' => 3,
                'total_hits_relation' => 'eq',
            ], JSON_THROW_ON_ERROR)),
            new HttpResponse(200, [], json_encode([
                'results' => [
                    ['doc_id' => 'd3', 'score' => 1.0, 'fields' => [['name' => 'tag', 'field_type' => 'Keyword', 'value' => '["d"]']]],
                ],
                'total_hits' => 3,
                'total_hits_relation' => 'eq',
            ], JSON_THROW_ON_ERROR)),
        ]);
        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock);
        $hits = iterator_to_array($client->namespace('docs')->iterate('', ['sort' => 'tag', 'select' => ['title']], pageSize: 2));

        self::assertSame(['d1', 'd2', 'd3'], array_map(static fn (array $h): string => $h['id'], $hits));
        $req1 = json_decode((string) $mock->calls[0]['body'], true, 512, JSON_THROW_ON_ERROR);
        $req2 = json_decode((string) $mock->calls[1]['body'], true, 512, JSON_THROW_ON_ERROR);
        self::assertSame(['title', 'tag'], $req1['source_includes']);
        self::assertSame([['tag' => ['order' => 'asc']], ['_id' => ['order' => 'asc']]], $req1['sort']);
        self::assertSame(['b', 'd2'], $req2['search_after']);
    }

    // -------------------------------------------------------------------------
    // F builders & KoshaNamespace facade operations
    // -------------------------------------------------------------------------

    public function testFilterAndAggregationBuilders(): void
    {
        self::assertSame(['term' => ['status' => 'open']], F::eq('status', 'open'));
        self::assertSame(['term' => ['year' => '2024']], F::eq('year', 2024));
        self::assertSame(['term' => ['active' => 'true']], F::eq('active', true));
        self::assertSame(['terms' => ['tag' => ['a', '2']]], F::anyOf('tag', ['a', 2]));
        self::assertSame(['range' => ['year' => ['gte' => '2020', 'lt' => '2025']]], F::range('year', gte: 2020, lt: 2025));
        self::assertSame(['range' => ['year' => ['gte' => '2020']]], F::range('year', ['gte' => 2020]));
        self::assertSame(['prefix' => ['code' => 'EU']], F::prefix('code', 'EU'));
        self::assertSame(['exists' => ['field' => 'tag']], F::exists('tag'));
        self::assertSame(['bool' => ['must_not' => [['exists' => ['field' => 'tag']]]]], F::missing('tag'));
        self::assertSame(
            ['bool' => ['must' => [['term' => ['a' => '1']], ['term' => ['b' => '2']]]]],
            F::allOf(F::eq('a', 1), F::eq('b', 2)),
        );
        self::assertSame(
            ['bool' => ['should' => [['term' => ['a' => '1']]], 'minimum_should_match' => 1]],
            F::either(F::eq('a', 1)),
        );
        self::assertSame(
            ['bool' => ['must_not' => [['term' => ['a' => '1']]]]],
            F::not(F::eq('a', 1)),
        );
        self::assertSame(
            ['geo_distance' => ['distance' => '5km', 'loc' => ['lat' => 48.85, 'lon' => 2.35]]],
            F::geoDistance('loc', 48.85, 2.35, '5km'),
        );
        self::assertSame(
            ['terms' => ['field' => 'status', 'size' => 5], 'aggs' => ['avg_p' => ['avg' => ['field' => 'price']]]],
            F::terms('status', 5, ['avg_p' => F::metric('avg', 'price')]),
        );
        self::assertSame(['histogram' => ['field' => 'price', 'interval' => 10]], F::histogram('price', 10));
        self::assertSame(
            ['date_histogram' => ['field' => 'at', 'calendar_interval' => 'month', 'time_zone' => 'UTC']],
            F::dateHistogram('at', calendarInterval: 'month', timeZone: 'UTC'),
        );
        self::assertSame(
            ['bool' => ['must' => [['term' => ['year' => '2024']], ['range' => ['price' => ['gte' => '10']]]]]],
            F::normalizeFilter(['bool' => ['must' => [['term' => ['year' => 2024]], ['range' => ['price' => ['gte' => 10]]]]]]),
        );
    }

    public function testNamespaceFacadeOperationsAndImmutability(): void
    {
        $mock = new MockHttpTransport([
            // create -> 409 already_exists with existOk=true
            new HttpResponse(409, [], '{"error":"exists","code":"already_exists","retryable":false}'),
            // setShards
            new HttpResponse(200, [], '{"shards":8}'),
            // get found
            new HttpResponse(200, [], '{"results":[{"doc_id":"42","score":0,"fields":[{"name":"title","field_type":"Text","value":"Found"},{"name":"id","field_type":"Keyword","value":"42"}]}]}'),
            // get not found
            new HttpResponse(200, [], '{"results":[]}'),
            // search with highlight + highlightTags + operator + timings + exactTotal
            new HttpResponse(200, [], '{"results":[],"total_hits":0,"total_hits_relation":"eq","timings":{"total_ms":1}}'),
            // semanticSearch
            new HttpResponse(200, [], '{"results":[],"total_hits":0,"total_hits_relation":"eq"}'),
            // hybridSearch
            new HttpResponse(200, [], '{"results":[],"total_hits":0,"total_hits_relation":"eq"}'),
            // count
            new HttpResponse(200, [], '{"results":[],"total_hits":77,"total_hits_relation":"eq"}'),
            // aggregate
            new HttpResponse(200, [], '{"results":[],"total_hits":77,"total_hits_relation":"eq","aggregations":{"by_s":{"buckets":[]}}}'),
            // createBranch + listBranches + deleteBranch
            new HttpResponse(200, [], '{"branch":"exp"}'),
            new HttpResponse(200, [], '{"branches":[{"name":"exp"}]}'),
            new HttpResponse(200, [], '{}'),
        ]);

        $client = new Kosha('http://mock.local', 'sk-test', transport: $mock);
        $base = $client->namespace('docs', types: ['status' => 'keyword']);
        $eventual = $base->withOptions(types: ['year' => 'integer'], consistency: 'eventual');

        // Immutability check
        self::assertSame(['status' => 'Keyword'], $base->types());
        self::assertNull($base->consistency());
        self::assertSame(['status' => 'Keyword', 'year' => 'Integer'], $eventual->types());
        self::assertSame('eventual', $eventual->consistency());
        self::assertSame(
            ['default_analyzer' => ['standard', 'stop', 'stem'], 'default_operator' => 'or'],
            Kosha::NATURAL_LANGUAGE_SCHEMA,
        );

        self::assertSame(['created' => false], $base->create(Kosha::NATURAL_LANGUAGE_SCHEMA));
        self::assertSame(['shards' => 8], $base->setShards(8));

        // setShards validation
        try {
            $base->setShards(257);
            self::fail('Expected KoshaConfigException for shards > 256');
        } catch (KoshaConfigException) {
            $this->addToAssertionCount(1);
        }

        // get found & not found
        self::assertSame(['id' => '42', 'title' => 'Found'], $base->get(42, select: ['title']));
        $getBody = json_decode((string) $mock->calls[2]['body'], true, 512, JSON_THROW_ON_ERROR);
        self::assertSame(["42\0"], $getBody['search_after']);
        self::assertSame(['title', 'id'], $getBody['source_includes']);
        self::assertStringContainsString('"match_all":{}', (string) $mock->calls[2]['body']);

        self::assertNull($base->get('missing'));

        // search options + highlight serialization
        $res = $eventual->search('what does user prefer?', [
            'operator' => 'or',
            'sort' => '-year',
            'highlight' => ['title'],
            'highlightTags' => ['<mark>', '</mark>'],
            'exactTotal' => true,
            'timings' => true,
        ]);
        self::assertSame(['total_ms' => 1], $res['diagnostics']['timings']);
        $searchPayload = (string) $mock->calls[4]['body'];
        self::assertStringContainsString('"fields":{"title":{}}', $searchPayload);
        $searchBody = json_decode($searchPayload, true, 512, JSON_THROW_ON_ERROR);
        self::assertSame('or', $searchBody['operator']);
        self::assertSame('eventual', $searchBody['consistency']);
        self::assertSame(['<mark>'], $searchBody['highlight']['pre_tags']);
        self::assertSame(['</mark>'], $searchBody['highlight']['post_tags']);
        self::assertSame([['year' => ['order' => 'desc']]], $searchBody['sort']);

        // semanticSearch
        $base->semanticSearch('emb', ['text' => 'contract', 'k' => 5, 'numCandidates' => 50, 'filter' => F::eq('status', 'open')]);
        $semBody = json_decode((string) $mock->calls[5]['body'], true, 512, JSON_THROW_ON_ERROR);
        self::assertSame('semantic', $semBody['mode']);
        self::assertSame('emb', $semBody['knn']['field']);
        self::assertSame('contract', $semBody['knn']['query_text']);
        self::assertSame(50, $semBody['knn']['num_candidates']);
        self::assertArrayNotHasKey('filter', $semBody);

        // hybridSearch
        $base->hybridSearch('breach', 'emb', ['k' => 20, 'limit' => 5, 'rankConstant' => 60]);
        $hybBody = json_decode((string) $mock->calls[6]['body'], true, 512, JSON_THROW_ON_ERROR);
        self::assertSame('hybrid', $hybBody['mode']);
        self::assertSame('breach', $hybBody['knn']['query_text']);
        self::assertSame(['rrf' => ['rank_constant' => 60]], $hybBody['rank']);

        // count & aggregate
        $cnt = $base->count(F::eq('status', 'open'));
        self::assertSame(77, $cnt['count']);
        self::assertTrue($cnt['exact']);

        $agg = $base->aggregate(['by_s' => F::terms('status')]);
        self::assertArrayHasKey('by_s', $agg['aggregations']);

        // branches
        $branch = $eventual->createBranch('exp');
        self::assertSame('exp', $branch->name());
        self::assertSame('eventual', $branch->consistency());
        self::assertSame([['name' => 'exp']], $eventual->listBranches());
        $branch->deleteBranch();

        // searchMany concurrency > 32 rejected
        try {
            $base->searchMany(['a'], concurrency: 33);
            self::fail('Expected KoshaConfigException');
        } catch (KoshaConfigException) {
            $this->addToAssertionCount(1);
        }
    }
}

/**
 * In-memory mock transport for deterministic unit tests.
 */
final class MockHttpTransport implements HttpTransportInterface
{
    /** @var list<array{method: string, url: string, headers: array<string, string>, body: ?string, timeoutSeconds: float}> */
    public array $calls = [];

    private int $idx = 0;

    /**
     * @param list<HttpResponse|\Throwable> $script
     */
    public function __construct(
        private readonly array $script,
    ) {
    }

    public function send(
        string $method,
        string $url,
        array $headers,
        ?string $body,
        float $timeoutSeconds,
    ): HttpResponse {
        $this->calls[] = [
            'method' => $method,
            'url' => $url,
            'headers' => $headers,
            'body' => $body,
            'timeoutSeconds' => $timeoutSeconds,
        ];

        $next = $this->script[$this->idx++] ?? new HttpResponse(200, [], '{}');
        if ($next instanceof \Throwable) {
            throw $next;
        }
        return $next;
    }
}

// -------------------------------------------------------------------------
// Minimal PSR-18 / PSR-17 / PSR-7 test doubles (no third-party dev deps)
// -------------------------------------------------------------------------

final class FakePsr18NetworkException extends \RuntimeException implements NetworkExceptionInterface
{
    public function getRequest(): RequestInterface
    {
        return new FakePsr7Request('GET', 'http://localhost');
    }
}

final class FakePsr18Client implements ClientInterface
{
    /** @var list<RequestInterface> */
    public array $sent = [];
    private int $idx = 0;

    /**
     * @param list<ResponseInterface|\Throwable> $responses
     */
    public function __construct(
        private readonly array $responses,
    ) {
    }

    public function sendRequest(RequestInterface $request): ResponseInterface
    {
        $this->sent[] = $request;
        $next = $this->responses[$this->idx++] ?? new FakePsr7Response(200, [], '{}');
        if ($next instanceof \Throwable) {
            throw $next;
        }
        return $next;
    }
}

final class FakePsr17Factory implements RequestFactoryInterface, StreamFactoryInterface
{
    public function createRequest(string $method, $uri): RequestInterface
    {
        return new FakePsr7Request($method, (string) $uri);
    }

    public function createStream(string $content = ''): StreamInterface
    {
        return new FakePsr7Stream($content);
    }

    public function createStreamFromFile(string $filename, string $mode = 'r'): StreamInterface
    {
        return new FakePsr7Stream((string) file_get_contents($filename));
    }

    public function createStreamFromResource($resource): StreamInterface
    {
        return new FakePsr7Stream((string) stream_get_contents($resource));
    }
}

final class FakePsr7Uri implements UriInterface
{
    public function __construct(private readonly string $uri)
    {
    }
    public function getScheme(): string { return (string) parse_url($this->uri, PHP_URL_SCHEME); }
    public function getAuthority(): string { return ''; }
    public function getUserInfo(): string { return ''; }
    public function getHost(): string { return (string) parse_url($this->uri, PHP_URL_HOST); }
    public function getPort(): ?int { $p = parse_url($this->uri, PHP_URL_PORT); return is_int($p) ? $p : null; }
    public function getPath(): string { return (string) parse_url($this->uri, PHP_URL_PATH); }
    public function getQuery(): string { return (string) parse_url($this->uri, PHP_URL_QUERY); }
    public function getFragment(): string { return (string) parse_url($this->uri, PHP_URL_FRAGMENT); }
    public function withScheme(string $scheme): UriInterface { return $this; }
    public function withUserInfo(string $user, ?string $password = null): UriInterface { return $this; }
    public function withHost(string $host): UriInterface { return $this; }
    public function withPort(?int $port): UriInterface { return $this; }
    public function withPath(string $path): UriInterface { return $this; }
    public function withQuery(string $query): UriInterface { return $this; }
    public function withFragment(string $fragment): UriInterface { return $this; }
    public function __toString(): string { return $this->uri; }
}

final class FakePsr7Stream implements StreamInterface
{
    public function __construct(private string $content = '')
    {
    }
    public function __toString(): string { return $this->content; }
    public function close(): void {}
    public function detach() { return null; }
    public function getSize(): ?int { return strlen($this->content); }
    public function tell(): int { return 0; }
    public function eof(): bool { return true; }
    public function isSeekable(): bool { return false; }
    public function seek(int $offset, int $whence = SEEK_SET): void {}
    public function rewind(): void {}
    public function isWritable(): bool { return false; }
    public function write(string $string): int { return 0; }
    public function isReadable(): bool { return true; }
    public function read(int $length): string { return substr($this->content, 0, $length); }
    public function getContents(): string { return $this->content; }
    public function getMetadata(?string $key = null) { return $key === null ? [] : null; }
}

final class FakePsr7Request implements RequestInterface
{
    /** @var array<string, list<string>> */
    private array $headers = [];
    private StreamInterface $body;
    private UriInterface $uri;

    public function __construct(private string $method, string $uri)
    {
        $this->uri = new FakePsr7Uri($uri);
        $this->body = new FakePsr7Stream('');
    }
    public function getProtocolVersion(): string { return '1.1'; }
    public function withProtocolVersion(string $version): RequestInterface { return clone $this; }
    public function getHeaders(): array { return $this->headers; }
    public function hasHeader(string $name): bool { return $this->findHeaderKey($name) !== null; }
    public function getHeader(string $name): array { $k = $this->findHeaderKey($name); return $k !== null ? $this->headers[$k] : []; }
    public function getHeaderLine(string $name): string { return implode(', ', $this->getHeader($name)); }
    public function withHeader(string $name, $value): RequestInterface
    {
        $clone = clone $this;
        $existing = $clone->findHeaderKey($name);
        if ($existing !== null) {
            unset($clone->headers[$existing]);
        }
        $clone->headers[$name] = is_array($value) ? array_values($value) : [(string) $value];
        return $clone;
    }
    public function withAddedHeader(string $name, $value): RequestInterface { return $this->withHeader($name, $value); }
    public function withoutHeader(string $name): RequestInterface { return clone $this; }
    public function getBody(): StreamInterface { return $this->body; }
    public function withBody(StreamInterface $body): RequestInterface { $c = clone $this; $c->body = $body; return $c; }
    public function getRequestTarget(): string { return $this->uri->getPath(); }
    public function withRequestTarget(string $requestTarget): RequestInterface { return clone $this; }
    public function getMethod(): string { return $this->method; }
    public function withMethod(string $method): RequestInterface { $c = clone $this; $c->method = $method; return $c; }
    public function getUri(): UriInterface { return $this->uri; }
    public function withUri(UriInterface $uri, bool $preserveHost = false): RequestInterface { $c = clone $this; $c->uri = $uri; return $c; }

    private function findHeaderKey(string $name): ?string
    {
        $lower = strtolower($name);
        foreach (array_keys($this->headers) as $k) {
            if (strtolower($k) === $lower) {
                return $k;
            }
        }
        return null;
    }
}

final class FakePsr7Response implements ResponseInterface
{
    private StreamInterface $body;

    /**
     * @param array<string, list<string>> $headers
     */
    public function __construct(
        private readonly int $status,
        private readonly array $headers,
        string $body,
    ) {
        $this->body = new FakePsr7Stream($body);
    }
    public function getProtocolVersion(): string { return '1.1'; }
    public function withProtocolVersion(string $version): ResponseInterface { return clone $this; }
    public function getHeaders(): array { return $this->headers; }
    public function hasHeader(string $name): bool { return $this->getHeader($name) !== []; }
    public function getHeader(string $name): array
    {
        $lower = strtolower($name);
        foreach ($this->headers as $k => $v) {
            if (strtolower($k) === $lower) {
                return $v;
            }
        }
        return [];
    }
    public function getHeaderLine(string $name): string { return implode(', ', $this->getHeader($name)); }
    public function withHeader(string $name, $value): ResponseInterface { return clone $this; }
    public function withAddedHeader(string $name, $value): ResponseInterface { return clone $this; }
    public function withoutHeader(string $name): ResponseInterface { return clone $this; }
    public function getBody(): StreamInterface { return $this->body; }
    public function withBody(StreamInterface $body): ResponseInterface { return clone $this; }
    public function getStatusCode(): int { return $this->status; }
    public function withStatus(int $code, string $reasonPhrase = ''): ResponseInterface { return clone $this; }
    public function getReasonPhrase(): string { return ''; }
}
