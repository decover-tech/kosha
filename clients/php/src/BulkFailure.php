<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * One failed batch within a bulk indexing operation.
 */
final class BulkFailure
{
    /**
     * @param list<string> $ids
     */
    public function __construct(
        public readonly int $batchIndex,
        public readonly array $ids,
        public readonly KoshaException $error,
    ) {
    }
}
