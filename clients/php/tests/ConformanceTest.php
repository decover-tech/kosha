<?php

declare(strict_types=1);

namespace Decover\Kosha\Tests;

use Decover\Kosha\BulkException;
use Decover\Kosha\CurlTransport;
use Decover\Kosha\Kosha;
use Decover\Kosha\KoshaException;
use Decover\Kosha\RetryPolicy;
use PHPUnit\Framework\TestCase;

/**
 * Shared SDK conformance suite (`clients/conformance`), PHP runner.
 *
 * `testConformanceRunnerImplementsSchema()` always runs offline.
 * `testConformanceSuite()` skips unless `KOSHA_CONFORMANCE_URL` is set.
 */
final class ConformanceTest extends TestCase
{
    private const CONF_LANG = 'php';

    /** @var list<string> */
    private const SUPPORTED_OPS = [
        'create_namespace',
        'list_namespaces',
        'delete_namespace',
        'put_schema',
        'get_schema',
        'upsert',
        'merge',
        'exists',
        'search',
        'search_all',
        'bulk_index',
        'delete_by_query',
        'flush',
        'stats',
        'whoami',
        'list_embedding_models',
        'raw_request',
    ];

    /** @var list<string> */
    private const SUPPORTED_MATCHERS = [
        'ok',
        'ids',
        'ids_unordered',
        'ids_include',
        'total_hits',
        'count',
        'unique',
        'indexed',
        'batches',
        'failed_ids',
        'error',
        'attempts',
        'attempts_min',
        'min_elapsed_ms',
        'max_elapsed_ms',
    ];

    private static function confRoot(): string
    {
        return dirname(__DIR__, 2) . '/conformance';
    }

    public function testConformanceRunnerImplementsSchema(): void
    {
        $raw = file_get_contents(self::confRoot() . '/case.schema.json');
        self::assertIsString($raw);
        /** @var array<string, mixed> $schema */
        $schema = json_decode($raw, true, 512, JSON_THROW_ON_ERROR);

        $wantOps = $schema['$defs']['op']['enum'];
        $gotOps = self::SUPPORTED_OPS;
        sort($wantOps);
        sort($gotOps);
        self::assertSame($wantOps, $gotOps, 'conformance ops mismatch');

        $wantMatchers = array_keys($schema['$defs']['expect']['properties']);
        $gotMatchers = self::SUPPORTED_MATCHERS;
        sort($wantMatchers);
        sort($gotMatchers);
        self::assertSame($wantMatchers, $gotMatchers, 'conformance matchers mismatch');

        // Template renderer sanity check
        self::assertSame('d0007', self::renderTemplate('d{i:04}', 7));
        self::assertSame('t2', self::renderTemplate('t{i%7}', 23));
        self::assertSame('x02-23', self::renderTemplate('x{i%7:02}-{i}', 23));
    }

    public function testConformanceSuite(): void
    {
        $confUrl = self::envOr('KOSHA_CONFORMANCE_URL', '');
        if ($confUrl === '') {
            $this->markTestSkipped('Set KOSHA_CONFORMANCE_URL to run the live conformance suite');
        }

        $confControl = self::envOr('KOSHA_CONFORMANCE_CONTROL', '');
        $defaultRunId = dechex(((int) round(microtime(true) * 1000.0)) % 2_176_782_336);
        $runId = self::envOr('KOSHA_CONFORMANCE_RUN_ID', $defaultRunId);

        $keys = [
            'default' => self::envOr('KOSHA_CONFORMANCE_API_KEY', 'sk-kosha-dev'),
            'small' => self::envOr('KOSHA_CONFORMANCE_SMALL_KEY', 'sk-conformance-small'),
            'limited' => self::envOr('KOSHA_CONFORMANCE_LIMITED_KEY', 'sk-conformance-limited'),
            'invalid' => 'sk-conformance-invalid',
        ];

        $big = str_repeat('x', 5000);
        $controlHttp = new CurlTransport();

        $files = glob(self::confRoot() . '/cases/*.json');
        self::assertIsArray($files);
        sort($files);
        self::assertNotEmpty($files, 'no conformance case files found');

        $cases = [];
        foreach ($files as $file) {
            $raw = file_get_contents($file);
            self::assertIsString($raw);
            /** @var list<array<string, mixed>> $parsed */
            $parsed = json_decode($raw, true, 512, JSON_THROW_ON_ERROR);
            foreach ($parsed as $case) {
                $cases[] = $case;
            }
        }

        foreach ($cases as $case) {
            $caseId = (string) $case['id'];
            $faults = is_array($case['faults'] ?? null) ? $case['faults'] : [];
            $steps = is_array($case['steps'] ?? null) ? $case['steps'] : [];

            $needsProxy = $faults !== [];
            foreach ($steps as $s) {
                $exp = is_array($s['expect'] ?? null) ? $s['expect'] : [];
                if (array_key_exists('attempts', $exp) || array_key_exists('attempts_min', $exp)) {
                    $needsProxy = true;
                    break;
                }
            }
            if ($needsProxy && $confControl === '') {
                continue;
            }

            $key = self::CONF_LANG . "-{$runId}-{$caseId}";
            $slug = (string) preg_replace('/[^a-z0-9]+/', '-', $caseId);
            $ns = 'conf-' . self::CONF_LANG . "-{$runId}-{$slug}";
            $tenant = is_string($case['tenant'] ?? null) && $case['tenant'] !== '' ? $case['tenant'] : 'default';
            $apiKey = $keys[$tenant];

            $failure = null;
            try {
                if ($faults !== []) {
                    self::controlCall($controlHttp, $confControl, 'POST', '/faults', [
                        'case' => $key,
                        'rules' => $faults,
                    ]);
                }

                $setupClient = self::buildClient($confUrl, $apiKey, null);
                foreach ($case['setup'] ?? [] as $setupStep) {
                    [, $err] = self::runOp($setupClient, $setupStep, $ns, $big, "{$key}#setup");
                    if ($err !== null) {
                        self::fail("case {$caseId} setup {$setupStep['op']} failed: {$err->getMessage()}");
                    }
                }

                foreach ($steps as $idx => $step) {
                    $tag = "{$key}#{$idx}";
                    /** @var array<string, mixed> $want */
                    $want = self::substitute($step['expect'] ?? [], $ns, $big);
                    $stepClient = self::buildClient($confUrl, $apiKey, $step['client'] ?? null);

                    $startedNs = hrtime(true);
                    [$res, $err] = self::runOp($stepClient, $step, $ns, $big, $tag);
                    $elapsedMs = (int) round((hrtime(true) - $startedNs) / 1_000_000.0);

                    if (!array_key_exists('error', $want) && $err !== null) {
                        $failure = "case {$caseId} step {$idx} ({$step['op']}) failed unexpectedly: {$err->getMessage()}";
                        break;
                    }

                    $matcherNames = array_keys($want);
                    sort($matcherNames);

                    foreach ($matcherNames as $name) {
                        $expected = $want[$name];
                        $msg = self::checkMatcher(
                            (string) $name,
                            $expected,
                            $res,
                            $err,
                            $elapsedMs,
                            $controlHttp,
                            $confControl,
                            $key,
                            $tag,
                        );
                        if ($msg !== null) {
                            $failure = "case {$caseId} step {$idx} ({$step['op']}) matcher {$name}: {$msg}";
                            break 2;
                        }
                    }
                }
            } finally {
                if ($faults !== [] && $confControl !== '') {
                    try {
                        self::controlCall($controlHttp, $confControl, 'DELETE', "/faults?case=" . rawurlencode($key), null);
                    } catch (\Throwable) {
                        // Best-effort fault cleanup
                    }
                }
                try {
                    $cleanupClient = new Kosha($confUrl, $apiKey, retry: new RetryPolicy(maxAttempts: 1));
                    self::runOp($cleanupClient, ['op' => 'delete_namespace', 'args' => []], $ns, $big, "{$key}#cleanup");
                } catch (\Throwable) {
                    // Best-effort namespace cleanup
                }
            }

            if ($failure !== null) {
                self::fail($failure);
            }
        }
    }

    /**
     * @param array<string, mixed>|null $cfg
     */
    private static function buildClient(string $baseUrl, string $apiKey, ?array $cfg): Kosha
    {
        $timeoutMs = 30000;
        $retryArgs = [];
        if ($cfg !== null) {
            if (isset($cfg['timeout_ms'])) {
                $timeoutMs = (int) $cfg['timeout_ms'];
            }
            if (isset($cfg['max_attempts'])) {
                $retryArgs['maxAttempts'] = (int) $cfg['max_attempts'];
            }
            if (isset($cfg['total_budget_ms'])) {
                $retryArgs['totalBudgetMs'] = (int) $cfg['total_budget_ms'];
            }
        }
        return new Kosha(
            baseUrl: $baseUrl,
            apiKey: $apiKey,
            timeoutMs: $timeoutMs,
            retry: $retryArgs === [] ? new RetryPolicy() : RetryPolicy::fromArray($retryArgs),
        );
    }

    /**
     * @param array<string, mixed> $step
     *
     * @return array{0: array<string, mixed>, 1: ?KoshaException}
     */
    private static function runOp(
        Kosha $client,
        array $step,
        string $ns,
        string $big,
        string $tag,
    ): array {
        $args = self::substitute($step['args'] ?? [], $ns, $big);
        if (!is_array($args)) {
            $args = [];
        }
        $target = isset($args['namespace']) && is_string($args['namespace']) ? $args['namespace'] : $ns;

        $callOpts = ['headers' => ['X-Conformance-Case' => $tag]];
        if (!empty($step['client']['retry_non_idempotent'])) {
            $callOpts['retryNonIdempotent'] = true;
        }

        $empty = [
            'ids' => [],
            'total_hits' => null,
            'count' => null,
            'indexed' => null,
            'batches' => null,
            'failed_ids' => [],
        ];

        $withIds = static function (array $ids) use ($empty): array {
            $r = $empty;
            $r['ids'] = array_values($ids);
            $r['count'] = count($ids);
            return $r;
        };

        $op = (string) $step['op'];
        try {
            switch ($op) {
                case 'create_namespace':
                    $schema = isset($args['schema']) && is_array($args['schema']) ? $args['schema'] : null;
                    $client->createNamespace($target, $schema, $callOpts);
                    return [$empty, null];

                case 'list_namespaces':
                    $r = $client->listNamespaces($callOpts);
                    $ids = [];
                    foreach ($r['namespaces'] ?? [] as $item) {
                        if (is_array($item) && isset($item['name'])) {
                            $ids[] = (string) $item['name'];
                        }
                    }
                    return [$withIds($ids), null];

                case 'whoami':
                    $r = $client->whoami($callOpts);
                    $scopes = isset($r['key']['scopes']) && is_array($r['key']['scopes']) ? $r['key']['scopes'] : [];
                    return [$withIds(array_map('strval', $scopes)), null];

                case 'list_embedding_models':
                    $r = $client->listEmbeddingModels($callOpts);
                    $ids = [];
                    foreach ($r['models'] ?? [] as $m) {
                        if (is_array($m) && isset($m['model'])) {
                            $ids[] = (string) $m['model'];
                        }
                    }
                    return [$withIds($ids), null];

                case 'delete_namespace':
                    $client->deleteNamespace($target, $callOpts);
                    return [$empty, null];

                case 'put_schema':
                    $client->nativeNamespace($target)->putSchema($args['schema'] ?? [], $callOpts);
                    return [$empty, null];

                case 'get_schema':
                    $r = $client->nativeNamespace($target)->getSchema($callOpts);
                    $fields = isset($r['schema']['fields']) && is_array($r['schema']['fields'])
                        ? array_keys($r['schema']['fields'])
                        : [];
                    sort($fields);
                    return [$withIds(array_map('strval', $fields)), null];

                case 'upsert':
                    $docs = self::parseDocuments($args['documents'] ?? []);
                    $r = $client->nativeNamespace($target)->upsert($docs, $callOpts);
                    $out = $empty;
                    $out['indexed'] = isset($r['indexed_count']) ? (int) $r['indexed_count'] : null;
                    return [$out, null];

                case 'merge':
                    $docs = self::parseDocuments($args['documents'] ?? []);
                    $r = $client->nativeNamespace($target)->merge($docs, $callOpts);
                    $out = $empty;
                    $out['indexed'] = isset($r['indexed_count']) ? (int) $r['indexed_count'] : null;
                    return [$out, null];

                case 'exists':
                    $r = $client->nativeNamespace($target)->exists($args['ids'] ?? [], $callOpts);
                    $existing = isset($r['existing']) && is_array($r['existing']) ? $r['existing'] : [];
                    return [$withIds(array_map('strval', $existing)), null];

                case 'search':
                    $r = $client->nativeNamespace($target)->search($args['body'] ?? [], $callOpts);
                    $ids = [];
                    foreach ($r['results'] ?? [] as $h) {
                        $ids[] = isset($h['doc_id']) ? (string) $h['doc_id'] : '';
                    }
                    $out = $withIds($ids);
                    $out['total_hits'] = isset($r['total_hits']) ? (int) $r['total_hits'] : null;
                    return [$out, null];

                case 'search_all':
                    $pageSize = isset($args['page_size']) ? (int) $args['page_size'] : null;
                    $ids = [];
                    foreach ($client->nativeNamespace($target)->searchAll($args['body'] ?? [], $pageSize, $callOpts) as $h) {
                        $ids[] = isset($h['doc_id']) ? (string) $h['doc_id'] : '';
                    }
                    return [$withIds($ids), null];

                case 'bulk_index':
                    $docs = self::parseDocuments($args['documents'] ?? []);
                    $bulkOpts = [];
                    if (isset($args['max_docs_per_batch'])) {
                        $bulkOpts['maxDocsPerBatch'] = (int) $args['max_docs_per_batch'];
                    }
                    if (isset($args['max_bytes_per_batch'])) {
                        $bulkOpts['maxBytesPerBatch'] = (int) $args['max_bytes_per_batch'];
                    }
                    if (isset($args['concurrency'])) {
                        $bulkOpts['concurrency'] = (int) $args['concurrency'];
                    }
                    if (isset($args['on_error'])) {
                        $bulkOpts['onError'] = (string) $args['on_error'];
                    }
                    $r = $client->nativeNamespace($target)->bulkIndex($docs, $bulkOpts, $callOpts);
                    $out = $empty;
                    $out['indexed'] = $r->indexed;
                    $out['batches'] = $r->batches;
                    $out['failed_ids'] = $r->failedIds();
                    return [$out, null];

                case 'delete_by_query':
                    $r = $client->nativeNamespace($target)->deleteByQuery($args['body'] ?? [], $callOpts);
                    $out = $empty;
                    $out['count'] = isset($r['deleted']) ? (int) $r['deleted'] : null;
                    return [$out, null];

                case 'flush':
                    $client->nativeNamespace($target)->flush($callOpts);
                    return [$empty, null];

                case 'stats':
                    $r = $client->nativeNamespace($target)->stats($callOpts);
                    $out = $empty;
                    $out['count'] = isset($r['documents']) ? (int) $r['documents'] : null;
                    return [$out, null];

                case 'raw_request':
                    $method = (string) ($args['method'] ?? 'GET');
                    $path = (string) ($args['path'] ?? '/');
                    $body = array_key_exists('body', $args) ? $args['body'] : null;
                    $client->request($method, $path, $body, $callOpts);
                    return [$empty, null];

                default:
                    self::fail("unknown conformance op {$op}");
            }
        } catch (BulkException $be) {
            $out = $empty;
            $out['indexed'] = $be->result->indexed;
            $out['batches'] = $be->result->batches;
            $out['failed_ids'] = $be->result->failedIds();
            return [$out, $be];
        } catch (KoshaException $e) {
            return [$empty, $e];
        }
    }

    /**
     * @param array<string, mixed> $res
     */
    private static function checkMatcher(
        string $name,
        mixed $expected,
        array $res,
        ?KoshaException $err,
        int $elapsedMs,
        CurlTransport $controlHttp,
        string $confControl,
        string $key,
        string $tag,
    ): ?string {
        switch ($name) {
            case 'ok':
                return null;

            case 'ids':
                $wantIds = is_array($expected) && isset($expected['generate'])
                    ? array_map(static fn (array $d): string => $d['id'], self::generateDocs($expected['generate']))
                    : $expected;
                return $res['ids'] === $wantIds
                    ? null
                    : 'got ' . json_encode($res['ids']) . ', want ' . json_encode($wantIds);

            case 'ids_unordered':
                $got = $res['ids'];
                $want = $expected;
                sort($got);
                sort($want);
                return $got === $want
                    ? null
                    : 'got ' . json_encode($got) . ', want ' . json_encode($want);

            case 'ids_include':
                $missing = [];
                foreach ($expected as $id) {
                    if (!in_array($id, $res['ids'], true)) {
                        $missing[] = $id;
                    }
                }
                return $missing === []
                    ? null
                    : 'missing ' . json_encode($missing) . ' in ' . json_encode($res['ids']);

            case 'total_hits':
            case 'count':
            case 'indexed':
            case 'batches':
                $got = $res[$name];
                $want = (int) $expected;
                if ($got === null) {
                    return "got null, want {$want}";
                }
                return $got === $want ? null : "got {$got}, want {$want}";

            case 'unique':
                $seen = [];
                foreach ($res['ids'] as $id) {
                    if (isset($seen["\0{$id}"])) {
                        return "duplicate id {$id}";
                    }
                    $seen["\0{$id}"] = true;
                }
                return null;

            case 'failed_ids':
                $got = $res['failed_ids'];
                $want = $expected;
                sort($got);
                sort($want);
                return $got === $want
                    ? null
                    : 'got ' . json_encode($got) . ', want ' . json_encode($want);

            case 'error':
                return self::checkError($expected, $err);

            case 'attempts':
            case 'attempts_min':
                $log = self::controlCall($controlHttp, $confControl, 'GET', '/log?case=' . rawurlencode($key), null);
                $n = 0;
                foreach ($log['requests'] ?? [] as $req) {
                    if (is_array($req) && isset($req['step']) && "{$key}#{$req['step']}" === $tag) {
                        $n++;
                    }
                }
                $wantN = (int) $expected;
                if ($name === 'attempts') {
                    return $n === $wantN ? null : "attempts got {$n}, want {$wantN}";
                }
                return $n >= $wantN ? null : "attempts {$n} < {$wantN}";

            case 'min_elapsed_ms':
                $wantMs = (int) $expected;
                return $elapsedMs >= $wantMs ? null : "elapsed {$elapsedMs}ms < {$wantMs}ms";

            case 'max_elapsed_ms':
                $wantMs = (int) $expected;
                return $elapsedMs <= $wantMs ? null : "elapsed {$elapsedMs}ms > {$wantMs}ms";

            default:
                return "unknown matcher {$name}";
        }
    }

    /**
     * @param array<string, mixed> $expected
     */
    private static function checkError(array $expected, ?KoshaException $err): ?string
    {
        if ($err === null) {
            return 'expected an error, the call succeeded';
        }
        if (isset($expected['kind']) && $err->kind() !== $expected['kind']) {
            return "error kind {$err->kind()}, want {$expected['kind']} ({$err->getMessage()})";
        }
        if (isset($expected['status']) && $err->status !== (int) $expected['status']) {
            return "status {$err->status}, want {$expected['status']} ({$err->getMessage()})";
        }
        if (isset($expected['code']) && $err->codeName !== (string) $expected['code']) {
            return "code {$err->codeName}, want {$expected['code']} ({$err->getMessage()})";
        }
        if (array_key_exists('retryable', $expected) && $err->retryable !== (bool) $expected['retryable']) {
            $got = $err->retryable ? 'true' : 'false';
            $want = $expected['retryable'] ? 'true' : 'false';
            return "retryable {$got}, want {$want}";
        }
        if (array_key_exists('has_request_id', $expected)) {
            $got = $err->requestId !== null && $err->requestId !== '';
            if ($got !== (bool) $expected['has_request_id']) {
                return 'has_request_id mismatch';
            }
        }
        if (isset($expected['retry_after_ms'])) {
            $got = $err->retryAfterMs ?? 0;
            if ($got !== (int) $expected['retry_after_ms']) {
                return "retry_after_ms {$got}, want {$expected['retry_after_ms']}";
            }
        }
        return null;
    }

    private static function renderTemplate(string $tmpl, int $i): string
    {
        return (string) preg_replace_callback(
            '/\{i(?:%(\d+))?(?::0(\d+))?\}/',
            static function (array $m) use ($i): string {
                $n = $i;
                if (isset($m[1]) && $m[1] !== '') {
                    $mod = max(1, (int) $m[1]);
                    $n = $i % $mod;
                }
                $s = (string) $n;
                if (isset($m[2]) && $m[2] !== '') {
                    $s = str_pad($s, (int) $m[2], '0', STR_PAD_LEFT);
                }
                return $s;
            },
            $tmpl,
        );
    }

    /**
     * @param array<string, mixed> $spec
     *
     * @return list<array<string, mixed>>
     */
    private static function generateDocs(array $spec): array
    {
        $count = (int) ($spec['count'] ?? 0);
        $idTmpl = (string) ($spec['id'] ?? '');
        $fieldsMap = is_array($spec['fields'] ?? null) ? $spec['fields'] : [];
        $names = array_keys($fieldsMap);
        sort($names);

        $out = [];
        for ($i = 0; $i < $count; $i++) {
            $fields = [];
            foreach ($names as $name) {
                $f = $fieldsMap[$name];
                $fields[] = [
                    'name' => (string) $name,
                    'field_type' => (string) ($f['type'] ?? ''),
                    'value' => self::renderTemplate((string) ($f['value'] ?? ''), $i),
                ];
            }
            $out[] = [
                'id' => self::renderTemplate($idTmpl, $i),
                'fields' => $fields,
            ];
        }
        return $out;
    }

    /**
     * @return list<array<string, mixed>>
     */
    private static function parseDocuments(mixed $v): array
    {
        if (is_array($v) && isset($v['generate']) && is_array($v['generate'])) {
            return self::generateDocs($v['generate']);
        }
        return is_array($v) ? array_values($v) : [];
    }

    private static function substitute(mixed $v, string $ns, string $big): mixed
    {
        if (is_string($v)) {
            return str_replace(['$NS', '$BIG'], [$ns, $big], $v);
        }
        if (is_array($v)) {
            $out = [];
            foreach ($v as $k => $val) {
                $out[$k] = self::substitute($val, $ns, $big);
            }
            return $out;
        }
        return $v;
    }

    /**
     * @param array<string, mixed>|null $body
     *
     * @return array<string, mixed>
     */
    private static function controlCall(
        CurlTransport $http,
        string $controlUrl,
        string $method,
        string $path,
        ?array $body,
    ): array {
        $url = rtrim($controlUrl, '/') . $path;
        $headers = ['Accept' => 'application/json'];
        $payload = null;
        if ($body !== null) {
            $headers['Content-Type'] = 'application/json';
            $payload = json_encode($body, JSON_UNESCAPED_UNICODE | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR);
        }
        $resp = $http->send($method, $url, $headers, $payload, 10.0);
        self::assertSame(200, $resp->status, "faultproxy {$method} {$path} returned {$resp->status}: {$resp->body}");
        if (trim($resp->body) === '') {
            return [];
        }
        $decoded = json_decode($resp->body, true, 512, JSON_THROW_ON_ERROR);
        return is_array($decoded) ? $decoded : [];
    }

    private static function envOr(string $name, string $default): string
    {
        $val = getenv($name);
        return is_string($val) && $val !== '' ? $val : $default;
    }
}
