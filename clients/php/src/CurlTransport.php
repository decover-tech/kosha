<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Default HTTP transport backed by PHP's `ext-curl`.
 *
 * Uses a persistent CurlHandle for HTTP keep-alive connection reuse on single
 * requests, and `curl_multi` for true bounded concurrency in `sendMulti()`.
 */
final class CurlTransport implements HttpTransportInterface
{
    /**
     * cURL error codes guaranteed to occur before any request bytes are written
     * (DNS lookup, connect failure, TLS handshake — safe to retry per RETRY.md rule 3).
     *
     * @var array<int, true>
     */
    private const BEFORE_WRITE_ERRNOS = [
        CURLE_COULDNT_RESOLVE_PROXY => true,
        CURLE_COULDNT_RESOLVE_HOST => true,
        CURLE_COULDNT_CONNECT => true,
        CURLE_SSL_CONNECT_ERROR => true,
        CURLE_SSL_CERTPROBLEM => true,
        CURLE_SSL_CIPHER => true,
        CURLE_SSL_CACERT => true,
        CURLE_SSL_CACERT_BADFILE => true,
    ];

    private ?\CurlHandle $handle = null;

    /**
     * @param float|null $connectTimeoutSeconds Optional TCP/TLS connect timeout ceiling in seconds
     * @param bool $verifySsl Verify TLS certificates (default true)
     * @param array<int, mixed> $curlOptions Extra CURLOPT_* overrides applied to every handle
     */
    public function __construct(
        private readonly ?float $connectTimeoutSeconds = null,
        private readonly bool $verifySsl = true,
        private readonly array $curlOptions = [],
    ) {
    }

    public function send(
        string $method,
        string $url,
        array $headers,
        ?string $body,
        float $timeoutSeconds,
    ): HttpResponse {
        if ($this->handle === null) {
            $ch = curl_init();
            if ($ch === false) {
                throw new KoshaConnectionException('failed to initialize cURL handle', beforeWrite: true);
            }
            $this->handle = $ch;
        } else {
            curl_reset($this->handle);
        }

        $headerBox = new \stdClass();
        $headerBox->headers = [];
        $timeoutMs = $this->configureHandle(
            $this->handle,
            $method,
            $url,
            $headers,
            $body,
            $timeoutSeconds,
            $headerBox,
        );

        $raw = curl_exec($this->handle);
        if ($raw === false) {
            $errno = curl_errno($this->handle);
            $err = curl_error($this->handle);
            throw $this->classifyError($errno, $err, $method, $url, $timeoutMs);
        }

        $status = (int) curl_getinfo($this->handle, CURLINFO_RESPONSE_CODE);
        /** @var array<string, string> $respHeaders */
        $respHeaders = $headerBox->headers;

        return new HttpResponse($status, $respHeaders, is_string($raw) ? $raw : '');
    }

    /**
     * Executes multiple HTTP requests concurrently with bounded concurrency via `curl_multi`.
     *
     * Preserves input array keys. Each returned value is either an HttpResponse
     * or a KoshaTimeoutException / KoshaConnectionException.
     *
     * @param array<int|string, array{
     *   method: string,
     *   url: string,
     *   headers: array<string, string>,
     *   body: ?string,
     *   timeoutSeconds: float
     * }> $requests
     *
     * @return array<int|string, HttpResponse|KoshaException>
     */
    public function sendMulti(array $requests, int $concurrency = 4): array
    {
        if ($requests === []) {
            return [];
        }

        $limit = max(1, $concurrency);
        $mh = curl_multi_init();
        $queue = [];
        foreach ($requests as $key => $req) {
            $queue[] = ['key' => $key, 'req' => $req];
        }

        $results = [];
        /** @var array<int, array{key: int|string, handle: \CurlHandle, headerBox: \stdClass, method: string, url: string, timeoutMs: int}> $inFlight */
        $inFlight = [];
        $queueIdx = 0;
        $queueLen = count($queue);

        $enqueue = function () use (&$queueIdx, $queueLen, $queue, &$inFlight, $mh, $limit, &$results): void {
            while ($queueIdx < $queueLen && count($inFlight) < $limit) {
                $item = $queue[$queueIdx++];
                $key = $item['key'];
                $req = $item['req'];

                $ch = curl_init();
                if ($ch === false) {
                    $results[$key] = new KoshaConnectionException('failed to initialize cURL handle', beforeWrite: true);
                    continue;
                }

                $headerBox = new \stdClass();
                $headerBox->headers = [];
                $timeoutMs = $this->configureHandle(
                    $ch,
                    $req['method'],
                    $req['url'],
                    $req['headers'],
                    $req['body'],
                    $req['timeoutSeconds'],
                    $headerBox,
                );

                curl_multi_add_handle($mh, $ch);
                $inFlight[spl_object_id($ch)] = [
                    'key' => $key,
                    'handle' => $ch,
                    'headerBox' => $headerBox,
                    'method' => $req['method'],
                    'url' => $req['url'],
                    'timeoutMs' => $timeoutMs,
                ];
            }
        };

        try {
            $enqueue();

            while ($inFlight !== []) {
                do {
                    $mrc = curl_multi_exec($mh, $active);
                } while ($mrc === CURLM_CALL_MULTI_PERFORM);

                while (($info = curl_multi_info_read($mh)) !== false) {
                    if ($info['msg'] !== CURLMSG_DONE) {
                        continue;
                    }
                    /** @var \CurlHandle $ch */
                    $ch = $info['handle'];
                    $id = spl_object_id($ch);
                    $meta = $inFlight[$id] ?? null;
                    unset($inFlight[$id]);

                    $errno = (int) $info['result'];
                    if ($meta !== null) {
                        if ($errno !== CURLE_OK) {
                            $err = curl_error($ch);
                            if ($err === '') {
                                $err = curl_strerror($errno) ?? "cURL error {$errno}";
                            }
                            $results[$meta['key']] = $this->classifyError(
                                $errno,
                                $err,
                                $meta['method'],
                                $meta['url'],
                                $meta['timeoutMs'],
                            );
                        } else {
                            $status = (int) curl_getinfo($ch, CURLINFO_RESPONSE_CODE);
                            $body = curl_multi_getcontent($ch);
                            /** @var array<string, string> $respHeaders */
                            $respHeaders = $meta['headerBox']->headers;
                            $results[$meta['key']] = new HttpResponse($status, $respHeaders, is_string($body) ? $body : '');
                        }
                    }

                    curl_multi_remove_handle($mh, $ch);
                    $enqueue();
                }

                if ($inFlight !== [] && $active > 0) {
                    $ready = curl_multi_select($mh, 0.05);
                    if ($ready === -1) {
                        usleep(1000);
                    }
                }
            }
        } finally {
            foreach ($inFlight as $meta) {
                curl_multi_remove_handle($mh, $meta['handle']);
            }
            curl_multi_close($mh);
        }

        // Preserve original input key order.
        $ordered = [];
        foreach (array_keys($requests) as $key) {
            $ordered[$key] = $results[$key];
        }
        return $ordered;
    }

    /**
     * @param array<string, string> $headers
     */
    private function configureHandle(
        \CurlHandle $ch,
        string $method,
        string $url,
        array $headers,
        ?string $body,
        float $timeoutSeconds,
        \stdClass $headerBox,
    ): int {
        $timeoutMs = max(1, (int) round($timeoutSeconds * 1000.0));
        $connectMs = $this->connectTimeoutSeconds !== null
            ? min($timeoutMs, max(1, (int) round($this->connectTimeoutSeconds * 1000.0)))
            : min($timeoutMs, 10000);

        $headerLines = ['Expect:'];
        foreach ($headers as $k => $v) {
            $headerLines[] = "{$k}: {$v}";
        }

        $opts = [
            CURLOPT_URL => $url,
            CURLOPT_CUSTOMREQUEST => strtoupper($method),
            CURLOPT_RETURNTRANSFER => true,
            CURLOPT_FOLLOWLOCATION => false,
            CURLOPT_NOSIGNAL => true,
            CURLOPT_TIMEOUT_MS => $timeoutMs,
            CURLOPT_CONNECTTIMEOUT_MS => $connectMs,
            CURLOPT_HTTPHEADER => $headerLines,
            CURLOPT_SSL_VERIFYPEER => $this->verifySsl,
            CURLOPT_SSL_VERIFYHOST => $this->verifySsl ? 2 : 0,
            CURLOPT_HEADERFUNCTION => static function (\CurlHandle $ch, string $line) use ($headerBox): int {
                $len = strlen($line);
                $trimmed = trim($line);
                if (str_starts_with(strtoupper($trimmed), 'HTTP/')) {
                    $headerBox->headers = [];
                    return $len;
                }
                $pos = strpos($line, ':');
                if ($pos !== false) {
                    $name = strtolower(trim(substr($line, 0, $pos)));
                    $val = trim(substr($line, $pos + 1));
                    if ($name !== '') {
                        $headerBox->headers[$name] = isset($headerBox->headers[$name])
                            ? $headerBox->headers[$name] . ', ' . $val
                            : $val;
                    }
                }
                return $len;
            },
        ];

        if ($body !== null) {
            $opts[CURLOPT_POSTFIELDS] = $body;
        } elseif (strtoupper($method) === 'HEAD') {
            $opts[CURLOPT_NOBODY] = true;
        }

        foreach ($this->curlOptions as $opt => $val) {
            $opts[$opt] = $val;
        }

        curl_setopt_array($ch, $opts);
        return $timeoutMs;
    }

    private function classifyError(
        int $errno,
        string $errorMsg,
        string $method,
        string $url,
        int $timeoutMs,
    ): KoshaException {
        if ($errno === CURLE_OPERATION_TIMEDOUT) {
            return new KoshaTimeoutException(
                "{$method} {$url} timed out after {$timeoutMs} ms: {$errorMsg}"
            );
        }

        $beforeWrite = isset(self::BEFORE_WRITE_ERRNOS[$errno])
            || (defined('CURLE_SSL_PINNEDPUBKEYNOTMATCH') && $errno === CURLE_SSL_PINNEDPUBKEYNOTMATCH)
            || (defined('CURLE_SSL_INVALIDCERTSTATUS') && $errno === CURLE_SSL_INVALIDCERTSTATUS);

        return new KoshaConnectionException(
            "{$method} {$url} failed (cURL #{$errno}): {$errorMsg}",
            beforeWrite: $beforeWrite,
        );
    }
}
