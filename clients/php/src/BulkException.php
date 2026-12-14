<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Raised when bulk indexing stops on a failed batch (`onError: 'stop'`);
 * `$result` carries the partial progress and failures.
 */
class BulkException extends KoshaException
{
    public function __construct(
        public readonly BulkResult $result,
    ) {
        $first = $result->failures[0] ?? null;
        $err = $first?->error;
        $batchIndex = $first?->batchIndex ?? 0;

        parent::__construct(
            message: $err !== null
                ? "bulk index stopped: batch {$batchIndex} failed: {$err->getMessage()}"
                : 'bulk index stopped',
            status: $err?->status ?? 0,
            codeName: $err?->codeName ?? 'unknown',
            retryable: $err?->retryable ?? false,
            retryAfterMs: $err?->retryAfterMs,
            requestId: $err?->requestId,
            details: $err?->details,
            attempts: $err?->attempts ?? 1,
            rawBody: $err?->rawBody,
            previous: $err,
        );
    }

    public function kind(): string
    {
        $first = $this->result->failures[0]->error ?? null;
        return $first !== null ? $first->kind() : parent::kind();
    }
}
