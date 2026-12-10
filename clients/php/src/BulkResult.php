<?php

declare(strict_types=1);

namespace Decover\Kosha;

/**
 * Aggregate outcome of a bulk indexing operation.
 */
final class BulkResult
{
    /**
     * @param list<BulkFailure> $failures
     */
    public function __construct(
        public int $indexed = 0,
        public int $batches = 0,
        public array $failures = [],
    ) {
    }

    /**
     * @return list<string>
     */
    public function failedIds(): array
    {
        $ids = [];
        foreach ($this->failures as $failure) {
            foreach ($failure->ids as $id) {
                $ids[] = $id;
            }
        }
        return $ids;
    }
}
